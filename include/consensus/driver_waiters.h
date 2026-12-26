// Driver's waiters: a call's frame and the run frame's wait, their hops between schedulers, and their resolution
#pragma once

#include "driver.h"

namespace kronuz::consensus {

template <class Sink>
inline Driver<Sink>::Call::~Call() {
	callback.reset();  // waits for a callback running on another thread
	if (waiter.owner) { driver.unlink(*static_cast<Group*>(waiter.owner), waiter); }
}

template <class Sink>
inline void Driver<Sink>::Call::Enter::await_resume() const {
	if (!call.waiter.home) { throw std::logic_error("a Driver call needs a running scheduler"); }
}

template <class Sink>
inline bool Driver<Sink>::Call::begin(GroupId id, bool needs_peer_check) {
	if (token.requested()) { return fail(std::make_exception_ptr(task::cancelled{})); }
	if (driver.stopping_) { return fail(std::make_exception_ptr(task::cancelled{})); }
	auto* g = driver.live(id);
	if (!g || g->closing) { return fail(std::make_exception_ptr(closed{})); }
	if (g->worker->fenced()) { return fail(std::make_exception_ptr(fenced(driver.fence_reason(*g)))); }
	if (needs_peer_check && driver.holder_ == Holder::entry && driver.has_peer(*g)) { return fail(std::make_exception_ptr(needs_peer{})); }
	if (waiter.kind != Kind::open && waiter.kind != Kind::committed) { waiter.request = driver.next_request(); }
	link(*g);
	return true;
}

template <class Sink>
inline bool Driver<Sink>::Call::resume_open() {
	if (!group->opened) { return false; }
	if (group->started) { fail({}); }
	return true;
}

template <class Sink>
inline bool Driver<Sink>::Call::fail(std::exception_ptr error) {
	waiter.error = std::move(error);
	if (waiter.owner) { driver.unlink(*static_cast<Group*>(waiter.owner), waiter); }
	failed = true;
	return false;
}

template <class Sink>
inline bool Driver<Sink>::Call::await_suspend(std::coroutine_handle<> h) {
	if (failed) {
		// Back to the caller's scheduler, then rethrow there.
		if (waiter.home == driver.scheduler_) { return false; }
		waiter.home.post(h);
		return true;
	}
	waiter.handle = h;
	callback.emplace(token, Cancel{&waiter});
	return true;
}

template <class Sink>
inline void Driver<Sink>::Call::await_resume() {
	if (waiter.state.load(std::memory_order_acquire) == Waiter::cancelled) { throw task::cancelled{}; }
	if (waiter.error) { std::rethrow_exception(waiter.error); }
}

template <class Sink>
inline void Driver<Sink>::Call::Cancel::operator()() const noexcept {
	if (!waiter->claim(Waiter::cancelled)) { return; }
	// The waiter's owner is read on the loop, in the hop: only the loop writes it.
	if (!driver_of(waiter).post_call(&hop, waiter)) { hop(waiter); }
}

template <class Sink>
inline void Driver<Sink>::Call::Cancel::hop(void* raw) {
	auto* w = static_cast<Waiter*>(raw);
	if (w->owner) { w->hop_to(w->owner, *w); }
	w->home.post(w->handle);
}

template <class Sink>
inline Driver<Sink>::Idle::~Idle() {
	callback.reset();
	if (driver.sleeper_ == &waiter) { driver.sleeper_ = nullptr; }
}

template <class Sink>
inline void Driver<Sink>::Idle::await_suspend(std::coroutine_handle<> h) {
	waiter.handle = h; waiter.owner = &driver; waiter.hop_to = [](void* owner, Waiter& w) noexcept {
		auto& d = *static_cast<Driver*>(owner);
		if (d.sleeper_ == &w) { d.sleeper_ = nullptr; }
		w.owner = nullptr;
	};
	driver.sleeper_ = &waiter;
	callback.emplace(stop, typename Call::Cancel{&waiter});
}

template <class Sink>
inline void Driver<Sink>::link(Group& g, Waiter& w) noexcept {
	w.owner = &g; w.owner_scheduler = scheduler_; w.hop_to = &Driver::cancelled_on_loop;
	w.prev = g.tail; w.next = nullptr;
	(g.tail ? g.tail->next : g.head) = &w;
	g.tail = &w;
}

template <class Sink>
inline void Driver<Sink>::unlink(Group& g, Waiter& w) noexcept {
	(w.prev ? w.prev->next : g.head) = w.next;
	(w.next ? w.next->prev : g.tail) = w.prev;
	w.owner = nullptr; w.prev = w.next = nullptr;
}

template <class Sink>
inline void Driver<Sink>::complete(Group& g, Waiter& w, std::exception_ptr error) noexcept {
	unlink(g, w);
	if (!w.claim(Waiter::completed)) { return; }
	w.error = std::move(error);
	w.home.post(w.handle);
}

template <class Sink>
inline void Driver<Sink>::cancelled_on_loop(void* owner, Waiter& w) noexcept {
	auto& g = *static_cast<Group*>(owner);
	auto& d = *g.driver;
	if (w.kind == Kind::checkpoint && w.checkpoint && g.worker) {
		// D8: before publication it is discarded; after, it finishes and the Sink hears.
		try { (void)g.worker->cancel_checkpoint(*w.checkpoint); } catch (...) {}
	}
	if (w.kind == Kind::open && w.capture && g.worker) { d.abandon_capture(g, "consensus: the founding was cancelled before its publication"); }
	d.unlink(g, w);
	d.mark_ready(g);
}

template <class Sink>
inline void Driver<Sink>::mark_ready(Group& g) noexcept {
	if (!g.queued) {
		g.queued = true; g.ready_next = nullptr;
		(ready_tail_ ? ready_tail_->ready_next : ready_head_) = &g;
		ready_tail_ = &g;
	}
	if (sleeper_ && sleeper_->claim(Waiter::completed)) {
		auto* s = std::exchange(sleeper_, nullptr);
		s->owner = nullptr;
		scheduler_.post(s->handle);
	}
}

template <class Sink>
inline void Driver<Sink>::fired(wheel::timer_entry& entry, bool expired) noexcept {
	if (!expired) { return; }
	auto& g = static_cast<Group&>(entry);
	g.driver->mark_ready(g);
}

template <class Sink>
inline void Driver<Sink>::settle(Group& g) {
	auto& w = *g.worker;
	if (w.fenced()) {
		report_fence(g);
		fail_all(g, std::make_exception_ptr(fenced(fence_reason(g))));
		if (g.closed) { return; }
	}
	if (auto activation = w.snapshot_activation(); activation && (!g.activating || g.activating->token != activation->token)) {
		g.activating = std::make_unique<SnapshotActivation>(*activation);
		auto* image = w.snapshot_image(activation->snapshot);
		if (!image) { throw std::logic_error("an activation without its image"); }
		sink_(g.id, ActivateImage{activation->token, {activation->descriptor.through, activation->descriptor.term}, *image});
	}
	for (auto* x = g.head; x;) {
		auto* next = x->next;
		if (x->kind == Kind::committed && w.committed() >= x->placement.index) {
			const auto term = w.term_at(x->placement.index);
			if (!term) { complete(g, *x, std::make_exception_ptr(compacted{})); }
			else if (*term != x->placement.term) { complete(g, *x, std::make_exception_ptr(superseded{})); }
			else { complete(g, *x); }
		} else if (x->kind == Kind::read && x->read_index && w.applied_index() >= *x->read_index) {
			complete(g, *x);
		} else if (x->kind == Kind::transfer && x->admitted) {
			if (w.role() != Role::Leader && w.leader() == x->target) { complete(g, *x); }
			else if ((w.role() != Role::Leader && w.leader() != 0) || (w.role() == Role::Leader && !w.transferring())) {
				complete(g, *x, std::make_exception_ptr(transfer_failed{}));
			}
		} else if (x->kind == Kind::checkpoint && x->checkpoint && !w.checkpoint_active(*x->checkpoint) && !x->published) {
			// Discarded without publishing (a capture the Core rejected, or a cancel).
			complete(g, *x, std::make_exception_ptr(rejected(RejectReason::InvalidCheckpoint)));
		}
		x = next;
	}
	if (g.closing) { close_step(g); }
}

template <class Sink>
inline void Driver<Sink>::fail_all(Group& g, std::exception_ptr error) {
	for (auto* x = g.head; x;) {
		auto* next = x->next;
		if (x->kind != Kind::close) { complete(g, *x, error); }
		x = next;
	}
	if (g.closing) { close_step(g); }
}

}  // namespace kronuz::consensus

// Driver's close (D8): refusing new calls, draining, the close's end, and leave's delete
#pragma once

#include "driver.h"

namespace kronuz::consensus {

template <class Sink>
inline void Driver<Sink>::erase(Group& g) {
	if (g.queued) {
		Group* before = nullptr;
		for (auto* x = ready_head_; x != &g; x = x->ready_next) { before = x; }
		(before ? before->ready_next : ready_head_) = g.ready_next;
		if (ready_tail_ == &g) { ready_tail_ = before; }
	}
	groups_.erase(g.id);
}

template <class Sink>
inline void Driver<Sink>::begin_close(Group& g) {
	g.closing = true;
	g.inbox.clear(); std::vector<Receive>().swap(g.inbox); g.notices.clear();
	if (g.install) { g.install->frames.clear(); }
	for (auto* x = g.head; x;) {
		auto* next = x->next;
		if (!holds_record(g, *x)) { complete(g, *x, std::make_exception_ptr(closed{})); }
		x = next;
	}
}

template <class Sink>
inline bool Driver<Sink>::holds_record(Group& g, Waiter& x) {
	switch (x.kind) {
	case Kind::close: return true;
	case Kind::propose: return x.admitted;
	case Kind::open: return g.io || g.watching || (g.worker && g.worker->awaiting_turn());  // its durable step
	case Kind::checkpoint: {
		if (!x.checkpoint || !g.worker) { return false; }
		CancelResult result = CancelResult::Stale;
		try { result = g.worker->cancel_checkpoint(*x.checkpoint); } catch (...) {}
		return result == CancelResult::TooLate;  // a started publication finishes
	}
	default: return false;
	}
}

template <class Sink>
inline void Driver<Sink>::close_step(Group& g) {
	bool others = false;
	for (auto* x = g.head; x;) {
		auto* next = x->next;
		if (x->kind == Kind::open && !holds_record(g, *x)) { complete(g, *x, std::make_exception_ptr(closed{})); }
		else if (x->kind != Kind::close) { others = true; }
		x = next;
	}
	if (others) { return; }
	auto& w = *g.worker;
	if (!g.retiring) { g.retiring = true; w.close(); }
	if (!w.drained() || g.io || g.watching) { return; }
	disarm(g);
	// The channel goes first, once drained: the closing Worker ended its transfer.
	if (g.install) { g.install->channel.run_one(tick(g)); g.install.reset(); }
	g.worker.reset();
	finish_close(g);
}

template <class Sink>
inline void Driver<Sink>::finish_close(Group& g) {
	bool leaving = false;
	for (auto* x = g.head; x; x = x->next) { leaving |= x->leaving; }
	const auto left = leaving ? remove(g.id) : nullptr;
	if (left && !stopping_ && settling(g.id, left)) { watch(g); return; }
	g.closed = true;
	for (auto* x = g.head; x;) { auto* next = x->next; complete(g, *x, x->leaving ? left : nullptr); x = next; }
}

template <class Sink>
inline std::exception_ptr Driver<Sink>::remove(GroupId id) noexcept {
	try {
		if (host_.status(id) == kronuz::journal::GroupStatus::none) { return nullptr; }
		host_.delete_group(id);
		return nullptr;
	} catch (...) { return removal_error(id, std::current_exception()); }
}

template <class Sink>
inline std::exception_ptr Driver<Sink>::removal_error(GroupId id, std::exception_ptr error) const noexcept {
	bool doubt = false, gone = false;
	try {
		const auto entry = host_.entry(id);
		doubt = entry && entry->in_doubt;
		gone = !doubt && host_.status(id) == kronuz::journal::GroupStatus::none;
	} catch (...) {}
	if (gone) { return error; }
	try { std::rethrow_exception(error); }
	catch (const std::system_error& e) { if (doubt || e.code() == std::errc::io_error) { return std::make_exception_ptr(close_in_doubt(e.what())); } }
	catch (const std::exception& e) { if (doubt) { return std::make_exception_ptr(close_in_doubt(e.what())); } }
	catch (...) {}
	return error;
}

template <class Sink>
inline bool Driver<Sink>::settling(GroupId id, const std::exception_ptr& error) const {
	try { std::rethrow_exception(error); }
	catch (const std::system_error& e) { return e.code() == std::errc::operation_would_block && turns_.staged(id); }
	catch (...) {}
	return false;
}

}  // namespace kronuz::consensus

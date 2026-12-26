// Driver's loop: the run frame, each group's step, its inputs' admission, the Worker's actions and IO, and the wheel
#pragma once

#include "driver.h"

namespace kronuz::consensus {

template <class Sink>
inline task::task<void> Driver<Sink>::loop(task::cancel_token stop) {
	try {
		for (;;) {
			if (stop.requested()) {
				shutdown();
				if (!in_flight_) { co_return; }
			}
			if (ready_head_) {
				pump();
				co_await task::yield();
				continue;
			}
			// Shutting down, only landing IO wakes the loop.
			co_await Idle(*this, stopping_ ? task::cancel_token{} : stop);
		}
	} catch (...) { shutdown(); throw; }
}

template <class Sink>
inline void Driver<Sink>::on_loop() const {
	assert((!task::current() || task::current() == scheduler_) && "a Driver's plain calls run on its loop");
}

template <class Sink>
inline auto Driver<Sink>::row(GroupId id) -> std::unique_ptr<Group> {
	auto group = std::make_unique<Group>();
	group->driver = this; group->id = id; group->fire = &Driver::fired;
	return group;
}

template <class Sink>
inline auto Driver<Sink>::live(GroupId id) -> Group* {
	auto found = groups_.find(id);
	return found == groups_.end() ? nullptr : found->second.get();
}

template <class Sink>
inline void Driver<Sink>::count_drop(GroupId id) {
	auto found = groups_.find(id);
	if (found != groups_.end()) { ++found->second->dropped; } else { ++dropped_unknown_; }
}

template <class Sink>
inline void Driver<Sink>::report_fence(Group& g) {
	if (std::exchange(g.fence_seen, true)) { return; }
	sink_(g.id, Fenced{fence_reason(g)});
	const auto& w = *g.worker;
	const Term term = w.term();
	if (!term) { return; }
	const NodeId local = w.configuration().local;
	auto membership = w.membership();
	if (!membership || membership->members.empty()) {
		for (auto voter : w.configuration().voters) { if (voter != local) { sink_(g.id, Send{voter, Gone{term}}); } }
		return;
	}
	for (const auto& member : membership->members) { if (member.incarnation != local) { sink_(g.id, Send{member.incarnation, Gone{term}}); } }
}

template <class Sink>
inline bool Driver<Sink>::has_peer(const Group& g) const {
	const auto& w = *g.worker;
	auto membership = w.membership();
	if (!membership) {
		for (auto voter : w.configuration().voters) { if (voter != w.configuration().local) { return true; } }
		return false;
	}
	for (const auto& member : membership->members) {
		if (voting(member.role) && member.incarnation != w.configuration().local) { return true; }
	}
	return false;
}

template <class Sink>
inline std::optional<MemberRole> Driver<Sink>::role_at(const Group& g, Index index) const {
	const auto& w = *g.worker;
	auto membership = w.membership_at(index);
	const auto* self = membership ? find_member(*membership, w.configuration().local) : nullptr;
	return self ? std::optional<MemberRole>(self->role) : std::nullopt;
}

template <class Sink>
inline bool Driver<Sink>::witness_range(Group& g, const Committed& range) {
	if (g.witnessed) { return true; }
	auto role = role_at(g, range.entries.back().index);
	if (!role) { role = role_at(g, range.first - 1); }
	g.witnessed = role == MemberRole::Witness;
	return g.witnessed;
}

template <class Sink>
inline Tick Driver<Sink>::tick(const Group& g) {
	const auto span = g.timing.election_max - g.timing.election_min + 1;
	return Tick{scheduler_.now() / 1'000'000, g.timing.election_min + random_() % span};
}

template <class Sink>
inline void Driver<Sink>::pump() {
	for (unsigned steps = 0; ready_head_ && steps < group_budget; ++steps) {
		auto& g = *ready_head_;
		ready_head_ = g.ready_next;
		if (!ready_head_) { ready_tail_ = nullptr; }
		g.queued = false; g.ready_next = nullptr;
		step(g);
		if (g.closed) { erase(g); host_.settle(loop_); }
	}
}

template <class Sink>
inline void Driver<Sink>::step(Group& g) {
	if (g.closed) { return; }
	if (!g.worker) { if (!g.watching) { finish_close(g); } return; }  // leave's delete, its Worker gone
	if (!g.opened) {  // created or recovered by neither call yet: only close moves it
		if (g.closing) { close_step(g); }
		return;
	}
	auto& w = *g.worker;
	bool exhausted = true;
	g.pressured = false;
	try {
		for (unsigned turn = 0; turn < turn_budget; ++turn) {
			bool progress = deliver(g);
			const auto result = w.run_one(tick(g));
			g.pressured = result == TurnResult::Pressure;
			// Before Start the Worker reclaims a pressured store first, so Pressure is final.
			if (g.pressured && !g.started) { g.fence_reason = over_headroom; w.fence(g.fence_reason); }
			progress |= result == TurnResult::Inventory || result == TurnResult::Stored || result == TurnResult::Completed || result == TurnResult::Maintenance;
			progress |= result == TurnResult::Idle && w.runnable();  // the Tick left work behind it
			progress |= drain(g);
			progress |= install_step(g);
			// What admission submits answers in the same turn (a Reject before settle()).
			if (admit(g)) { progress = true; drain(g); }
			const bool was_retiring = g.retiring;
			settle(g);
			if (g.closed) { return; }
			progress |= g.retiring && !was_retiring;  // the retirement turns follow at once
			if (!progress) { exhausted = false; break; }
		}
	} catch (const std::exception& error) {
		// A throw mid-step (a Sink's included) leaves its batch half delivered: the group fences.
		if (g.fence_reason.empty()) { g.fence_reason = error.what(); }
		w.fence(g.fence_reason);
		g.pressured = false;
		fail_all(g, std::make_exception_ptr(fenced(fence_reason(g))));
	}
	if (g.closed) { return; }
	if (w.awaiting_turn() && !g.watching && !stopping_) { watch(g); }  // after shutdown, never again: D8
	if (exhausted) { mark_ready(g); return; }
	arm(g);
}

template <class Sink>
inline bool Driver<Sink>::drain(Group& g) {
	auto& w = *g.worker;
	auto actions = w.take_actions();
	bool progress = !actions.empty();
	dispatch(g, std::move(actions));
	while (auto operation = w.take_io_operation()) { launch(g, std::move(operation)); progress = true; }
	return progress;
}

template <class Sink>
inline void Driver<Sink>::arm(Group& g) {
	auto& w = *g.worker;
	std::uint64_t at = w.next_deadline();
	at = at > max_ms ? never : at * 1'000'000;
	if (g.pressured && at <= scheduler_.now()) { at = scheduler_.now() + retry_ns; }
	const bool waiting = !g.inbox.empty() || !g.notices.empty() || unadmitted(g) || g.retiring || (g.install && !g.install->frames.empty());
	if (waiting && !g.io && !g.watching) { at = std::min(at, scheduler_.now() + retry_ns); }
	// An incoming image ends at the channel's receive timeout, which only a step sees: a
	// resting group wakes for it, and once a timeout later while the image waits on its answer.
	if (g.install && g.install->channel.incoming_snapshot()) {
		const auto timeout = g.timing.snapshot_timeout * 1'000'000;
		auto deadline = g.install->active + timeout;
		if (deadline <= scheduler_.now()) { deadline = scheduler_.now() + timeout; }
		at = std::min(at, deadline);
	}
	if (at == never) { disarm(g); return; }
	scheduler_.arm(g, at);
}

template <class Sink>
inline Token Driver<Sink>::start_nonce() {
	std::random_device entropy;
	const Token nonce = (Token(entropy()) << 32) ^ entropy();
	return nonce ? nonce : 1;
}

template <class Sink>
inline bool Driver<Sink>::unadmitted(const Group& g) const {
	for (auto* w = g.head; w; w = w->next) { if (!w->admitted && w->kind != Kind::open) { return true; } }
	return false;
}

template <class Sink>
inline bool Driver<Sink>::deliver(Group& g) {
	auto& w = *g.worker;
	bool progress = false;
	if (g.applied) { w.applied(*g.applied); g.applied.reset(); progress = true; }
	if (g.application_failure) { w.application_failed(g.application_failure->first, std::move(g.application_failure->second)); g.application_failure.reset(); progress = true; }
	if (g.activation && g.activating) {
		auto [token, failure] = std::move(*g.activation); g.activation.reset();
		if (token == g.activating->token) {
			if (failure) { w.snapshot_activation_failed(g.activating->snapshot, token); } else { w.snapshot_activated(g.activating->snapshot, token); }
			g.activating.reset();
		} else { ++g.dropped; }
		progress = true;
	} else if (g.activation) { g.activation.reset(); ++g.dropped; }
	return progress;
}

template <class Sink>
inline bool Driver<Sink>::admit(Group& g) {
	auto& w = *g.worker;
	if (!g.started) {
		if (!g.opened) { return false; }
		if (!w.ready()) {
			bool fed = false;
			for (auto* x = g.head; x && !g.closing; x = x->next) {
				if (x->kind == Kind::open && x->capture) { fed |= feed(g, *x); }
			}
			return fed;
		}
		// D5/X5: a Tick first, so Start sees the loop's clock, then Start.
		if (w.try_submit(tick(g)) != SubmitResult::Accepted || w.try_submit(Start{start_nonce()}) != SubmitResult::Accepted) { return false; }
		g.started = true;
		for (auto* x = g.head; x;) { auto* next = x->next; if (x->kind == Kind::open) { complete(g, *x); } x = next; }
		return true;
	}
	bool progress = false;
	while (!g.closing && !g.notices.empty()) {
		Event event = g.notices.front();
		if (w.try_submit_retained(event) != SubmitResult::Accepted) { break; }
		g.notices.erase(g.notices.begin()); progress = true;
	}
	std::size_t taken = 0;
	while (!g.closing && taken < g.inbox.size()) {
		Event event = std::move(g.inbox[taken]);
		SubmitResult result;
		try { result = w.try_submit_retained(event); }
		catch (const std::exception&) { ++g.dropped; ++taken; continue; }  // a malformed message
		if (result == SubmitResult::Busy || result == SubmitResult::Pressure) { g.inbox[taken] = std::move(std::get<Receive>(event)); break; }
		++taken; progress = true;
	}
	g.inbox.erase(g.inbox.begin(), g.inbox.begin() + static_cast<std::ptrdiff_t>(taken));
	if (g.inbox.empty()) { std::vector<Receive>().swap(g.inbox); }  // an idle group holds no buffer
	for (auto* x = g.head; x && !g.closing;) {
		auto* next = x->next;
		// A waiter its token claimed is unlinked by the hop on its way: never submitted.
		if (x->admitted || x->kind == Kind::open || x->kind == Kind::close || x->state.load(std::memory_order_acquire) != Waiter::linked) { x = next; continue; }
		if (x->kind == Kind::checkpoint) {
			if (!reserve(g, *x)) { break; }
			progress = true; x = next; continue;
		}
		if (holder_ == Holder::entry && x->kind != Kind::repair && has_peer(g)) { complete(g, *x, std::make_exception_ptr(needs_peer{})); x = next; continue; }
		SubmitResult result;
		// A change on a lazy leader asks once per term for the term's NoOp; the Core is busy
		// until it commits, so the change waits (docs/mechanisms/lazy-noop.md).
		if (std::holds_alternative<ChangeMembership>(*x->event) && w.noop_deferred() && x->noop != w.term()) {
			Event noop = AppendNoOp{0};
			if (w.try_submit_retained(noop) != SubmitResult::Accepted) { break; }
			x->noop = w.term(); progress = true;
		}
		try { result = w.try_submit_retained(*x->event); }
		catch (...) { complete(g, *x, std::current_exception()); x = next; continue; }
		if (result == SubmitResult::Busy || result == SubmitResult::Pressure) { break; }
		if (result == SubmitResult::Fenced) { break; }  // settle() fails every waiter
		x->admitted = true; x->event.reset(); progress = true;
		x = next;
	}
	for (auto* x = g.head; x; x = x->next) {
		if (x->kind == Kind::checkpoint && x->checkpoint) { progress |= offer(g, *x); }
	}
	return progress;
}

template <class Sink>
inline auto Driver<Sink>::find(Group& g, RequestId request) -> Waiter* {
	if (!request) { return nullptr; }
	for (auto* x = g.head; x; x = x->next) { if (x->request == request && x->admitted) { return x; } }
	return nullptr;
}

template <class Sink>
inline void Driver<Sink>::dispatch(Group& g, Actions actions) {
	for (auto& action : actions) {
		std::visit([&](auto&& value) {
			using T = std::decay_t<decltype(value)>;
			if constexpr (std::is_same_v<T, ProposalPlaced>) {
				if (auto* x = find(g, value.request)) { x->placement = {value.term, value.index}; complete(g, *x); }
			} else if constexpr (std::is_same_v<T, Reject>) {
				if (auto* x = find(g, value.request)) { complete(g, *x, std::make_exception_ptr(rejected(value.reason))); }
			} else if constexpr (std::is_same_v<T, ReadReady>) {
				if (auto* x = find(g, value.request)) { x->read_index = value.index; }
			} else if constexpr (std::is_same_v<T, RepairCompleted>) {
				if (auto* x = find(g, value.request)) { x->repaired = value; complete(g, *x); } else { sink_(g.id, std::move(value)); }
			} else if constexpr (std::is_same_v<T, CheckpointPublished>) {
				if (auto* x = find(g, value.request)) { x->published = value; complete(g, *x); } else { sink_(g.id, std::move(value)); }
			} else if constexpr (std::is_same_v<T, Fenced>) {
				g.fence_reason = value.reason;
				report_fence(g);
			} else if constexpr (std::is_same_v<T, Committed>) {
				// A witness keeps the log but no application state: it acknowledges its own ranges.
				if (witness_range(g, value)) { g.applied = Applied{value.entries.back().index}; mark_ready(g); } else { sink_(g.id, std::move(value)); }
			} else if constexpr (std::is_same_v<T, Send> || std::is_same_v<T, RoleChanged> ||
				std::is_same_v<T, SnapshotNeeded> || std::is_same_v<T, SnapshotTransmit> || std::is_same_v<T, SnapshotReleased>) {
				sink_(g.id, std::move(value));
			}
		}, std::move(action));
	}
}

template <class Sink>
inline void Driver<Sink>::launch(Group& g, std::shared_ptr<kronuz::journal::IOOperation> operation) {
	++g.io; ++in_flight_;
	auto ran = io_.run(operation, shutdown_.token());
	task::spawn(scheduler_, std::move(ran), [this, &g, operation](std::exception_ptr error) {
		--g.io; --in_flight_;
		if (error && g.worker && !operation->done()) {
			std::string reason = "storage operation failed";
			try { std::rethrow_exception(error); } catch (const std::exception& e) { reason = e.what(); } catch (...) {}
			g.worker->storage_operation_failed(operation, std::move(reason));
		}
		mark_ready(g);
	});
}

template <class Sink>
inline void Driver<Sink>::watch(Group& g) {
	g.watching = true; ++g.io; ++in_flight_;
	const auto next = std::max(turns_.sequence(g.id), turns_.retired(g.id)) + 1;
	task::spawn(scheduler_, turns_.durable(g.id, next, shutdown_.token()), [this, &g](std::exception_ptr) {
		g.watching = false; --g.io; --in_flight_;
		mark_ready(g);
	});
}

template <class Sink>
inline void Driver<Sink>::shutdown() {
	if (!stopping_) {
		stopping_ = true;
		shutdown_.request(task::cancel_reason::shutdown);
	}
	for (auto& [id, group] : groups_) {
		auto& g = *group;
		for (auto* x = g.head; x;) {
			auto* next = x->next;
			unlink(g, *x);
			if (x->claim(Waiter::cancelled)) { x->home.post(x->handle); }
			x = next;
		}
	}
}

}  // namespace kronuz::consensus

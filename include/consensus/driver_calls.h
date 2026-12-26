// Driver's calls: the plain ones on the loop and the task calls, with create's and recover's refusals
#pragma once

#include "driver.h"

namespace kronuz::consensus {

template <class Sink>
inline Driver<Sink>::Driver(Seams seams, Sink& sink)
	: scheduler_(seams.scheduler), io_(seams.io), host_(seams.host), turns_(seams.host.driver(seams.loop)), loop_(seams.loop), sink_(sink),
	  random_(seams.seed ? seams.seed : std::random_device{}()) {
	if (!scheduler_ || !io_) { throw std::invalid_argument("a Driver needs a scheduler and a completion driver"); }
}

template <class Sink>
inline Driver<Sink>::~Driver() {
	for (auto& [id, group] : groups_) { disarm(*group); }
}

template <class Sink>
inline task::task<void> Driver<Sink>::run(task::cancel_token stop) {
	if (holder_ != Holder::none) { throw std::logic_error("the Driver is already running"); }
	holder_ = Holder::reactor;
	struct Release { Driver& d; ~Release() { d.holder_ = Holder::none; } } release{*this};
	co_await loop(std::move(stop));
}

template <class Sink>
inline void Driver<Sink>::open(GroupId id, GroupOptions options) {
	on_loop();
	if (groups_.contains(id)) { throw std::logic_error("the group is open on this Driver"); }
	if (host_.loop(id) != loop_) { throw std::invalid_argument("the group is placed on another loop"); }
	// The Scheduler's clock stops in suspend, which breaks a read lease (read-lease.md, Clock).
	if (options.timing.lease_drift) { throw std::invalid_argument("a Driver serves no read leases: its clock stops in suspend"); }
	auto group = row(id);
	group->timing = options.timing; group->inbox_limit = options.inbox;
	group->worker = std::make_unique<Worker>(host_, id, std::move(options.configuration), options.admission, options.limits, options.timing, options.scheduling, options.snapshots);
	group->worker->write_version(write_version_);
	if (options.founding) { group->founding = std::make_unique<Membership>(std::move(*options.founding)); }
	groups_.emplace(id, std::move(group));
}

template <class Sink>
inline void Driver<Sink>::receive(GroupId id, Receive message) {
	on_loop();
	auto* g = live(id);
	if (!g || g->closing) { count_drop(id); return; }
	if (g->inbox.size() >= g->inbox_limit) { ++g->dropped; return; }
	g->inbox.push_back(std::move(message)); mark_ready(*g);
}

template <class Sink>
inline void Driver<Sink>::applied(GroupId id, Applied completion) {
	on_loop();
	auto* g = live(id);
	if (!g) { count_drop(id); return; }
	g->applied = completion; mark_ready(*g);
}

template <class Sink>
inline void Driver<Sink>::application_failed(GroupId id, Index through, std::string reason) {
	on_loop();
	auto* g = live(id);
	if (!g) { count_drop(id); return; }
	g->application_failure.emplace(through, std::move(reason)); mark_ready(*g);
}

template <class Sink>
inline void Driver<Sink>::transfer(GroupId id, NodeId source, std::string frame) {
	on_loop();
	auto* g = live(id);
	if (!g || g->closing || !g->worker->snapshot_policy()) { count_drop(id); return; }
	auto& in = installing(*g);
	if (in.frames.size() >= g->inbox_limit) { ++g->dropped; return; }
	in.frames.emplace_back(source, std::move(frame)); mark_ready(*g);
}

template <class Sink>
inline void Driver<Sink>::activated(GroupId id, Token token) {
	on_loop();
	auto* g = live(id);
	if (!g) { count_drop(id); return; }
	g->activation.emplace(token, std::nullopt); mark_ready(*g);
}

template <class Sink>
inline void Driver<Sink>::activation_failed(GroupId id, Token token, std::string reason) {
	on_loop();
	auto* g = live(id);
	if (!g) { count_drop(id); return; }
	g->activation.emplace(token, std::move(reason)); mark_ready(*g);
}

template <class Sink>
inline void Driver<Sink>::peer_limits(GroupId id, PeerLimits limits) {
	on_loop();
	auto* g = live(id);
	if (!g || g->closing) { count_drop(id); return; }
	g->notices.emplace_back(limits); mark_ready(*g);
}

template <class Sink>
inline void Driver<Sink>::wake(GroupId id) {
	on_loop();
	auto* g = live(id);
	if (!g || g->closing) { count_drop(id); return; }
	g->notices.emplace_back(Wake{}); mark_ready(*g);
}

template <class Sink>
inline void Driver<Sink>::write_version(std::uint32_t version) {
	on_loop();
	check_write_version(version); write_version_ = version;
	for (auto& [id, group] : groups_) { if (group->worker) { group->worker->write_version(version); } }
}

template <class Sink>
inline void Driver<Sink>::leader_gone(NodeId node) {
	on_loop();
	for (auto& [id, group] : groups_) {
		auto& g = *group;
		if (g.closing || !g.started || g.worker->role() != Role::Follower || g.worker->leader_node() != node) { continue; }
		g.notices.emplace_back(LeaderGone{node}); mark_ready(g);
	}
}

template <class Sink>
inline std::uint64_t Driver<Sink>::dropped(GroupId id) const {
	auto found = groups_.find(id);
	return found == groups_.end() ? dropped_unknown_ : found->second->dropped;
}

template <class Sink>
inline std::optional<Index> Driver<Sink>::witness_bound(GroupId id) const {
	auto found = groups_.find(id);
	if (found == groups_.end() || !found->second->worker) { return std::nullopt; }
	return found->second->worker->witness_bound();
}

template <class Sink>
inline auto Driver<Sink>::state(GroupId id) const -> std::optional<GroupState> {
	auto found = groups_.find(id);
	if (found == groups_.end() || !found->second->worker) { return std::nullopt; }
	const auto& w = *found->second->worker;
	return GroupState{w.role(), w.term(), w.leader(), w.committed(), w.applied_index(), w.last_index(), w.membership().value_or(Membership{}), w.committed_membership().value_or(Membership{}), w.resting(), found->second->install && found->second->install->channel.incoming_snapshot().has_value()};
}

template <class Sink>
inline std::optional<std::string> Driver<Sink>::closed_state(GroupId id) const {
	auto found = groups_.find(id);
	if (found == groups_.end()) { return std::nullopt; }
	const auto& g = *found->second;
	if (!g.started || g.closing || g.head || !g.inbox.empty()) { return std::nullopt; }
	auto state = g.worker->closed_state();
	if (!state) { return std::nullopt; }
	return encode_closed_state(*state, closed_identity(id, *g.worker));
}

template <class Sink>
inline std::size_t Driver<Sink>::armed_group_timers() const {
	std::size_t armed = 0;
	for (const auto& [id, group] : groups_) { armed += group->armed(); }
	return armed;
}

template <class Sink>
inline std::vector<std::uint64_t> Driver<Sink>::waiting_groups() const {
	std::vector<std::uint64_t> ids;
	for (const auto& [id, group] : groups_) { if (group->head) { ids.push_back(id); } }
	std::sort(ids.begin(), ids.end());
	return ids;
}

template <class Sink>
inline task::task<void> Driver<Sink>::create(GroupId id, kronuz::journal::Identity identity, task::cancel_token token) {
	Call call(*this, Kind::open, std::move(token));
	co_await call.enter();
	if (call.begin(id, false) && !call.resume_open()) {
		try {
			if (call.group->founding) { call.group->worker->found(std::move(*call.group->founding)); call.group->founding.reset(); }
			call.group->worker->create(identity); call.group->opened = true;
		}
		catch (...) { call.fail(opening_error(id)); }
	}
	co_await call;
}

template <class Sink>
template <capture Capture>
inline task::task<void> Driver<Sink>::create_from_capture(GroupId id, kronuz::journal::Identity identity, Capture source, Term term, task::cancel_token token) {
	Call call(*this, Kind::open, std::move(token));
	co_await call.enter();
	if (call.begin(id, false)) {
		auto& g = *call.group;
		try {
			if (g.opened || host_.status(id) != kronuz::journal::GroupStatus::none) { throw exists(); }
			if (g.founding) { g.worker->found(std::move(*g.founding)); g.founding.reset(); }
			auto metadata = source.metadata();
			g.worker->create_from_capture(identity, metadata, term);
			auto& w = call.waiter;
			w.capture = &source;
			w.read = [](void* c, std::span<char> out) -> std::size_t { return static_cast<Capture*>(c)->read(out); };
			g.opened = true;
		}
		catch (...) { call.fail(opening_error(id)); }
	}
	co_await call;
}

template <class Sink>
template <class Restore>
inline task::task<void> Driver<Sink>::recover(GroupId id, Restore restore, task::cancel_token token) {
	return recover(id, std::move(restore), std::nullopt, std::move(token));
}

template <class Sink>
template <class Restore>
inline task::task<void> Driver<Sink>::recover(GroupId id, Restore restore, std::optional<std::string> closed, task::cancel_token token) {
	return recover(id, std::move(restore), std::move(closed), {}, std::move(token));
}

template <class Sink>
template <class Restore>
inline task::task<void> Driver<Sink>::recover(GroupId id, Restore restore, std::optional<std::string> closed, std::vector<LogBoundary> accept, task::cancel_token token) {
	Call call(*this, Kind::open, std::move(token));
	co_await call.enter();
	if (call.begin(id, false) && !call.resume_open()) {
		try {
			auto& w = *call.group->worker;
			std::optional<ClosedState> reopen;  // refused before any recovery IO
			if (closed) { reopen = decode_closed_state(*closed, closed_identity(id, w)); }
			w.recover(std::move(restore));
			if (reopen) { w.reopen(*reopen); }
			if (auto refused = refuse(*call.group, accept)) { call.fail(std::move(refused)); }
			call.group->opened = true;
		}
		catch (...) { call.fail(opening_error(id)); }
	}
	co_await call;
}

template <class Sink>
inline task::task<Placement> Driver<Sink>::propose(GroupId id, std::string command, task::cancel_token token) {
	Call call(*this, Kind::propose, std::move(token));
	co_await call.enter();
	if (call.begin(id, true)) { call.waiter.event = Propose{call.waiter.request, std::move(command)}; }
	co_await call;
	co_return call.waiter.placement;
}

template <class Sink>
inline task::task<void> Driver<Sink>::committed(GroupId id, Placement placement, task::cancel_token token) {
	Call call(*this, Kind::committed, std::move(token));
	co_await call.enter();
	call.waiter.placement = placement;
	call.waiter.admitted = true;  // nothing to submit: the commit index decides
	call.begin(id, true);
	co_await call;
}

template <class Sink>
inline task::task<Placement> Driver<Sink>::change_membership(GroupId id, Membership next, task::cancel_token token) {
	Call call(*this, Kind::propose, std::move(token));
	co_await call.enter();
	if (call.begin(id, true)) { call.waiter.event = ChangeMembership{call.waiter.request, std::move(next)}; }
	co_await call;
	co_return call.waiter.placement;
}

template <class Sink>
inline task::task<Placement> Driver<Sink>::append_noop(GroupId id, task::cancel_token token) {
	Call call(*this, Kind::propose, std::move(token));
	co_await call.enter();
	if (call.begin(id, true)) { call.waiter.event = AppendNoOp{call.waiter.request}; }
	co_await call;
	co_return call.waiter.placement;
}

template <class Sink>
inline task::task<void> Driver<Sink>::transfer_leadership(GroupId id, NodeId target, task::cancel_token token) {
	Call call(*this, Kind::transfer, std::move(token));
	co_await call.enter();
	if (call.begin(id, true)) { call.waiter.target = target; call.waiter.event = TransferLeadership{call.waiter.request, target}; }
	co_await call;
}

template <class Sink>
inline task::task<RepairCompleted> Driver<Sink>::repair(GroupId id, LogBoundary boundary, task::cancel_token token) {
	Call call(*this, Kind::repair, std::move(token));
	co_await call.enter();
	if (call.begin(id, false)) { call.waiter.event = Repair{call.waiter.request, boundary}; }
	co_await call;
	co_return *call.waiter.repaired;
}

template <class Sink>
inline task::task<RepairCompleted> Driver<Sink>::reinstall(GroupId id, task::cancel_token token) {
	Call call(*this, Kind::reinstall, std::move(token));
	co_await call.enter();
	if (call.begin(id, true)) { call.waiter.event = RequestInstall{call.waiter.request}; }
	co_await call;
	co_return *call.waiter.repaired;
}

template <class Sink>
template <capture Capture>
inline task::task<CheckpointPublished> Driver<Sink>::checkpoint(GroupId id, std::uint64_t application_cap, Capture source, task::cancel_token token) {
	Call call(*this, Kind::checkpoint, std::move(token));
	co_await call.enter();
	auto& w = call.waiter;
	w.capture = &source; w.cap = application_cap;
	w.metadata = [](void* c) -> CaptureMetadata { return static_cast<Capture*>(c)->metadata(); };
	w.read = [](void* c, std::span<char> out) -> std::size_t { return static_cast<Capture*>(c)->read(out); };
	call.begin(id, false);
	co_await call;
	co_return *w.published;
}

template <class Sink>
inline task::task<ReadReady> Driver<Sink>::read(GroupId id, task::cancel_token token) {
	Call call(*this, Kind::read, std::move(token));
	co_await call.enter();
	if (call.begin(id, true)) { call.waiter.event = Read{call.waiter.request}; }
	co_await call;
	co_return ReadReady{call.waiter.request, *call.waiter.read_index};
}

template <class Sink>
inline task::task<void> Driver<Sink>::closing(GroupId id, bool leaving, Close mode) {
	Call call(*this, Kind::close, {});
	co_await call.enter();
	// After shutdown nothing steps the loop: close completes as every other call does.
	if (stopping_) { call.fail(std::make_exception_ptr(task::cancelled{})); co_await call; co_return; }
	auto found = groups_.find(id);
	if (found == groups_.end()) {
		if (!leaving) { co_await call.leave(); co_return; }
		if (host_.loop(id) != loop_) { call.fail(std::make_exception_ptr(std::invalid_argument("the group is placed on another loop"))); co_await call; co_return; }
		found = groups_.emplace(id, row(id)).first;
	}
	auto& g = *found->second;
	call.waiter.admitted = true; call.waiter.leaving = leaving; call.waiter.deferred = mode == Close::deferred;
	call.link(g);
	if (g.worker) {
		bool now = false;
		for (auto* x = g.head; x; x = x->next) { now |= x->kind == Kind::close && !x->deferred; }
		g.worker->close_mode(now ? Close::now : Close::deferred);
	}
	if (!g.closing) { begin_close(g); }
	mark_ready(g);
	co_await call;
}

template <class Sink>
inline ClosedIdentity Driver<Sink>::closed_identity(GroupId id, const Worker& w) const {
	auto entry = host_.entry(id);
	if (!entry) { throw kronuz::journal::Corruption("closed state of a group the host does not hold"); }
	const auto& c = w.configuration();
	return {c.cluster, c.configuration, id, entry->incarnation, c.local};
}

template <class Sink>
inline std::exception_ptr Driver<Sink>::refuse(Group& g, const std::vector<LogBoundary>& accept) {
	auto& w = *g.worker;
	if (accept.empty() || std::any_of(accept.begin(), accept.end(), [&](LogBoundary b) { return w.retains_suffix(b); })) { return nullptr; }
	const auto base = w.base_boundary();
	const auto last = w.last_index();
	g.fence_reason = "consensus: the recovered log retains no accepted boundary: base (" + std::to_string(base.index) + ", term " + std::to_string(base.term) + "), last " + std::to_string(last);
	w.fence(g.fence_reason); g.fence_seen = true;
	return std::make_exception_ptr(recover_refused(g.fence_reason, base, last, w.membership().value_or(Membership{})));
}

template <class Sink>
inline std::exception_ptr Driver<Sink>::opening_error(GroupId id) {
	auto error = std::current_exception();
	try { std::rethrow_exception(error); }
	catch (const std::system_error& e) {
		if (e.code() == std::errc::io_error && !host_.holding(id)) { return std::make_exception_ptr(close_in_doubt(e.what())); }
	} catch (...) {}
	return error;
}

}  // namespace kronuz::consensus

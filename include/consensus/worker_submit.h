// Worker's admission: an event's submission and its continuation pack, and the frames held until they can step
#pragma once

#include "worker.h"

namespace kronuz::consensus {

inline kronuz::journal::StorageResources Worker::continuation_pack(const Limits& limits, const RetainedStatePolicy& retained) {
	auto tick = plan_event(Tick{}, false, limits, retained);
	kronuz::journal::StorageResources pack{};
	for (std::size_t i = 0; i < tick.count; ++i) { pack = kronuz::journal::detail::resources_add(pack, kronuz::journal::Journal::append_footprint(tick.appends[i].encoded_bytes).peak); }
	auto rpc = kronuz::journal::Journal::append_footprint(storage_batch_size(true, true, limits.rpc_entries)).peak;
	pack.logical_bytes = std::max(pack.logical_bytes, rpc.logical_bytes);
	return pack;
}

inline bool Worker::hold(Receive& receive) {
	if (!ready() || !receive.more.empty()) { return false; }
	auto slot = std::find_if(held_.begin(), held_.end(), [&](const Receive& held) { return held.authenticated_peer == receive.authenticated_peer; });
	if (!scheduling_.follower_batch_bytes || !scheduling_.follower_batch_entries) {
		if (!timing_.lease_drift) { return false; }
		if (slot == held_.end()) { held_.push_back(std::move(receive)); } else { *slot = std::move(receive); }
		return true;
	}
	auto append = std::get_if<AppendRequest>(&receive.message);
	if (!core_->busy() || !append || append->entries.empty() || (!held_.empty() && slot == held_.end())) { return false; }
	if (slot != held_.end()) {
		const auto& last = slot->more.empty() ? std::get<AppendRequest>(slot->message) : slot->more.back();
		if (append->term != last.term || append->previous != last.previous + last.entries.size()) { return false; }
	}
	std::size_t bytes = 0;
	for (const auto& e : append->entries) { bytes += e.payload.size(); }
	if (held_entries_ > scheduling_.follower_batch_entries || append->entries.size() > scheduling_.follower_batch_entries - held_entries_ || held_bytes_ > scheduling_.follower_batch_bytes || bytes > scheduling_.follower_batch_bytes - held_bytes_) { return false; }
	held_bytes_ += bytes; held_entries_ += append->entries.size();
	if (slot == held_.end()) { held_.push_back(std::move(receive)); }
	else { slot->at = std::max(slot->at, receive.at); slot->more.push_back(std::move(*append)); }
	return true;
}

inline bool Worker::holds(NodeId peer) const noexcept {
	return std::any_of(held_.begin(), held_.end(), [&](const Receive& held) { return held.authenticated_peer == peer; });
}

inline TurnResult Worker::submit_held() {
	Event event = std::move(held_.front()); held_.erase(held_.begin());
	if (held_.empty()) { held_bytes_ = held_entries_ = 0; }
	const auto result = submit_retained(event, false);
	return result == SubmitResult::Accepted ? TurnResult::Idle : result == SubmitResult::Pressure ? TurnResult::Pressure :
		result == SubmitResult::Fenced ? TurnResult::Fenced : TurnResult::Blocked;
}

inline SubmitResult Worker::submit(Event event, bool maintenance_tick) {
	return submit_retained(event, maintenance_tick);
}

inline SubmitResult Worker::submit_retained(Event& event, bool maintenance_tick) {
	if (maintenance_tick && !std::holds_alternative<Tick>(event)) { throw std::logic_error("maintenance admission requires Tick"); }
	// Validate even under backpressure; internal events never enter here.
	auto plan = plan_event(event, core_ && core_->busy(), limits_, scheduling_.retained);
	// A leader's Tick campaigns for nothing: it is planned as the D3 removal it proposes, if any.
	if (core_ && core_->role() == Role::Leader && std::holds_alternative<Tick>(event)) {
		auto removal = core_->removal();
		plan = removal ? plan_event(ChangeMembership{0, std::move(*removal)}, false, limits_, scheduling_.retained) : EventAdmissionPlan{};
	}
	if (store_.fenced() && !failed_) { fail("storage fenced outside worker"); }
	if (fenced()) { return SubmitResult::Fenced; }
	auto* proposal = std::get_if<Propose>(&event);
	auto* receive = std::get_if<Receive>(&event);
	const bool waiting = waits(proposal, maintenance_tick);
	// Read leases: a frame the Worker cannot step now (it waits, or its sender's held frame is
	// ahead of it) has its lease part stepped; one with nothing else left is done, any other takes
	// its sender's slot (docs/mechanisms/read-lease.md, "The lease step").
	if (receive && timing_.lease_drift && (waiting || holds(receive->authenticated_peer))) {
		if (!ready() || !output_.empty()) { return SubmitResult::Busy; }
		try {
			auto step = core_->lease_step(*receive);
			ingest(std::move(step.actions));
			if (fenced()) { return SubmitResult::Fenced; }
			if (step.done) { return SubmitResult::Accepted; }
		} catch (const std::exception& error) { fail(error.what()); return SubmitResult::Fenced; }
		return hold(*receive) ? SubmitResult::Accepted : SubmitResult::Busy;
	}
	if (receive && !timing_.lease_drift && hold(*receive)) { return SubmitResult::Accepted; }  // D15
	if (waiting) { return SubmitResult::Busy; }
	// A repair or an install request waits for a checkpoint or image in flight, and for a
	// delivered range: the capture predates it, and the request stops delivery.
	if ((std::holds_alternative<Repair>(event) || std::holds_alternative<RequestInstall>(event)) && (checkpoint_ || delivered_)) { return SubmitResult::Busy; }
	try {
		// A proposal pays into the staged batch, not the event's pack: the batch's one permit
		// grows to hold it, and its first proposal reserves the batch's commit continuation.
		if (proposal) {
			auto staged = store_.reserve_append(kronuz::journal::AdmissionClass::Normal,
				storage_batch_size(true, true, core_->staged() + 1 + core_->noop_deferred(), checked_add(core_->staged_bytes(), proposal->command.size())));
			if (!staged) { return SubmitResult::Pressure; }
			if (!staged_continuation_) {
				staged_continuation_ = store_.reserve_append(kronuz::journal::AdmissionClass::Control, storage_batch_size(true, false));
				if (!staged_continuation_) { return SubmitResult::Pressure; }
			}
			staged_permit_ = std::move(staged);
			plan.count = 0;
		}
		std::array<std::optional<kronuz::journal::AppendReservation>, 3> acquired;
		for (std::size_t i = 0; i < plan.count; ++i) {
			acquired[i] = store_.reserve_append(plan.appends[i].kind, plan.appends[i].encoded_bytes);
			if (!acquired[i]) { return SubmitResult::Pressure; }
		}
		if (!proposal) { pack_ = std::move(acquired); pack_count_ = plan.count; pack_next_ = 0; }
		started_ |= std::holds_alternative<Start>(event);
		ingest(core_->step(std::move(event))); if (!maintenance_tick) { ++foreground_; }
		return fenced() ? SubmitResult::Fenced : SubmitResult::Accepted;
	} catch (const std::exception& error) { fail(error.what()); return SubmitResult::Fenced; }
}

inline bool Worker::waits(const Propose* proposal, bool maintenance_tick) const noexcept {
	return !ready() || !output_.empty() || ((maintenance_due() || timer_blocked_) && !maintenance_tick) || cutover_debt_ || completion_ || application_ ||
		(proposal ? !core_->takes(proposal->command.size()) : core_->busy());
}

}  // namespace kronuz::consensus

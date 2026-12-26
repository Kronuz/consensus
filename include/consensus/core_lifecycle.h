// Core's lifecycle: construction, the step, Start, reopen and close, fencing and retirement
#pragma once

#include "core.h"

namespace kronuz::consensus {

inline Core::Core(FixedConfiguration configuration, RecoveredState recovered, Limits limits, Timing timing, Flow flow, RetainedStatePolicy retained)
	: configuration_(std::move(configuration)), hard_(recovered.hard), durable_(hard_),
	base_index_(recovered.base_index), base_term_(recovered.base_term), limits_(limits), retained_(retained), timing_(timing), election_delay_(timing.election_min), applied_(recovered.applied_index) {
	retained_detail::validate_policy(retained_, limits_);
	if (!retained_detail::metadata_valid(recovered, recovered.entries.size(), retained_)) { throw std::invalid_argument("invalid recovered retained state"); }
	flow_ = flow;
	if (flow_.pipeline == 0 || flow_.window_bytes == 0) { throw std::invalid_argument("invalid replication flow"); }
	// Read leases: a leader at rest sends no grant, and the follower's ring holds every answer
	// sent within a round trip (a pipeline and a heartbeat).
	if (timing.lease_drift && (timing.lease_drift >= million || timing.quiesce || flow_.pipeline > lease_ring - 2 || timing.election_min <= lease_rounding)) {
		throw std::invalid_argument("invalid read lease timing");
	}
	if (timing.lease_drift) { held_ = std::make_unique<FollowerLease>(); }
	if (configuration_ != recovered.configuration || configuration_.local == 0 || limits.voters > 31) {
		throw std::invalid_argument("invalid or mismatched fixed configuration");
	}
	if (recovered.membership) {
		// A joining node (Track C, D5) starts with no membership; it learns one from the log.
		base_membership_ = *recovered.membership;
	} else {
		if (configuration_.voters.size() > limits.voters) { throw std::invalid_argument("invalid voters"); }
		std::set<NodeId> voters(configuration_.voters.begin(), configuration_.voters.end());
		if (configuration_.voters.empty() || configuration_.voters.size() > limits.voters || voters.size() != configuration_.voters.size() ||
			voters.contains(0) || !voters.contains(configuration_.local)) {
			throw std::invalid_argument("invalid voters");
		}
		base_membership_ = fixed_membership(configuration_);
	}
	if (limits.command_bytes == 0 || limits.rpc_entries == 0 || limits.log_entries == 0 || limits.reads == 0 || limits.uncommitted_entries == 0 ||
		limits.control_entries == 0 || limits.control_entries > limits.log_entries ||
		limits.command_bytes > limits.rpc_bytes || limits.rpc_bytes > limits.log_bytes ||
		timing.heartbeat == 0 || timing.rpc_timeout == 0 || timing.snapshot_timeout == 0 || timing.election_min <= timing.heartbeat ||
		timing.election_max < timing.election_min) { throw std::invalid_argument("invalid consensus limits or timing"); }
	retained_detail::Cursor validator(base_index_, base_term_, hard_.term, retained_);
	for (const auto& entry : recovered.entries) {
		if (!validator.accept(entry.index, entry.term, entry.kind, entry.payload) ||
			!fits(entry, recovered_limits(entry.index))) { throw std::invalid_argument("invalid recovered entry"); }
		note_append(entry);
	}
	log_bytes_ = validator.usage().payload_bytes;
	for (auto& entry : recovered.entries) { entries_.push_back(std::move(entry)); }
}

inline void Core::begin_retirement() noexcept {
	if (retiring_) { return; }
	retiring_ = true; capture_owner_->core = nullptr;
	entries_.clear(); log_bytes_ = 0; staged_.clear(); staged_bytes_ = 0;
}

inline bool Core::retirement_step(detail::RetirementBudget& budget) noexcept {
	if (!retiring_) { return false; }
	if (pending_) {
		if (!detail::retire_actions(pending_->deferred, budget)) { return false; }
		pending_.reset();
	}
	if (install_) {
		if (!detail::retire_actions(install_->deferred, budget)) { return false; }
		install_.reset();
	}
	if (captured_) {
		if (!detail::retire_entries(captured_->state_.entries, budget)) { return false; }
		captured_.reset();
	}
	while (!reads_.empty()) {
		if (!budget.consume()) { return false; }
		reads_.pop_back();
	}
	while (!forwarded_.empty()) {
		if (!budget.consume()) { return false; }
		forwarded_.pop_back();
	}
	while (!peers_.empty()) {
		if (!budget.consume()) { return false; }
		peers_.erase(peers_.begin());
	}
	while (!grants_.empty()) {
		if (!budget.consume()) { return false; }
		grants_.erase(grants_.begin());
	}
	entries_.retire(budget);
	return retirement_drained();
}

inline bool Core::retirement_drained() const noexcept {
	return retiring_ && !pending_ && !install_ && !captured_ && reads_.empty() && forwarded_.empty() &&
		peers_.empty() && grants_.empty() && !entries_.charged_entries();
}

inline std::optional<ClosedState> Core::closed_state() const {
	if (!started_ || retiring_ || role_ == Role::Fenced || busy() || !staged_.empty() || delivered_through_ || reinstall_ || applied_ != durable_.commit_index ||
		base_index_ != applied_ || membership().members.empty()) { return std::nullopt; }
	return ClosedState{durable_, {last_index(), log_term(last_index())}, membership(), membership_index(), leader_};
}

inline bool Core::reopen(const ClosedState& closed) {
	if (started_) { throw std::logic_error("reopen after start"); }
	if (auto why = closed_detail::invalid(closed, configuration_.local)) { throw std::invalid_argument(why); }
	if (closed.hard != durable_ || closed.last != LogBoundary{last_index(), log_term(last_index())} ||
		closed.membership != membership() || closed.membership_index != membership_index()) { return false; }
	// A leader with no entry of its term resumes lazy only under condition (1).
	if (closed.leader == configuration_.local && closed.last.term != closed.hard.term && !defers_noop(closed.hard.commit_index, closed.last.index)) { return false; }
	resume_ = closed.leader; term_record_ = true;
	return true;
}

inline Actions Core::step(Event event) {
	if (retiring_) { return {}; }
	Actions output;
	if (role_ == Role::Fenced) { return output; }
	retire_log();
	try {
		const bool rested = resting_; const auto followed = std::pair{hard_.term, leader_}; const auto held = std::pair{last_index(), hard_.commit_index};
		if (resting_ && wakes(event)) { wake(output); }
		std::visit([&](auto&& value) { handle(std::move(value), output); }, std::move(event));
		if (!resting_ && leader_at_rest()) { resting_ = true; }
		reacknowledge(rested && held == std::pair{last_index(), hard_.commit_index}, followed, output);
	}
	catch (const std::exception& error) { fence(error.what(), output); }
	return output;
}

inline void Core::fence(std::string reason, Actions& output) {
	output.clear(); release_snapshots(SnapshotReleaseReason::Fenced, output);
	role_ = Role::Fenced; pending_.reset(); install_.reset(); reinstall_.reset(); peers_.clear(); reads_.clear(); forwarded_.clear();
	staged_.clear(); staged_bytes_ = 0;
	output.emplace_back(Fenced{std::move(reason)});
}

inline void Core::handle(Start start, Actions& output) {
	if (started_) { return; }
	started_ = true; start_ = start.nonce; reset_election();
	// Read leases: the start guard. A replica stamped its last leader contact before this
	// reading, so its guard runs from here; nothing tells it when (read-lease.md).
	if (held_) { leader_contact_ = now_; }
	// A reopen resumes its closed term: as its leader, or following the leader it knew.
	if (resume_ == configuration_.local) {
		lead(); noop_deferred_ = log_term(last_index()) != hard_.term; output.emplace_back(RoleChanged{role_, hard_.term, leader_});
		// Its previous start's grants are unknown: a TimeoutNow waits E - d past this reading.
		if (held_) { timeout_after_ = now_ + timing_.election_min - lease_rounding; }
	}
	else if (resume_) { follower(resume_, output); leader_contact_ = now_; }
	// X5: the only voter, with no witness, needs nobody's vote: its election is due at once,
	// so the next Tick campaigns at the same clock and its admission funds the ballot (with a
	// lease and a prior term, once its start guard opens: drive).
	else if (lone_voter()) { election_deadline_ = now_; }
	deliver(output);
}

inline void Core::handle(Failed failure, Actions& output) {
	if (failure.source == FailureSource::Storage) {
		if (install_) { if (install_->published || failure.token != install_->token) { return; } }
		else if (!pending_ || failure.token != pending_->token) { return; }
	} else if (failure.token != delivered_through_ || delivered_through_ == 0) { return; }
	fence(std::move(failure.error), output);
}

}  // namespace kronuz::consensus

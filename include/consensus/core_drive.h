// Core's clock: Tick, its deadlines, the drive, and quiescence's rest and wake (docs/mechanisms/quiescence.md)
#pragma once

#include "core.h"

namespace kronuz::consensus {

inline std::uint64_t Core::next_deadline() const {
	if (!started_ || retiring_ || role_ == Role::Fenced) { return maximum; }
	if (busy()) { return std::min(held_ && role_ == Role::Leader && !install_ && !peers_.empty() ? heartbeat_deadline_ : maximum, forwarded_deadline()); }
	if (entries_.retired_entries() || !staged_.empty()) { return now_; }  // a step retires a slice of erased entries; a Tick persists staged proposals
	if (resting_) { return maximum; }
	if (role_ != Role::Leader) { return std::min({is_voter(configuration_.local) && hard_.term != maximum ? election_deadline_ : maximum, acknowledge_at_, install_deadline(), forwarded_deadline()}); }
	// D3, D9: no clock, only a drive. A removal is due once its entry fits: nothing is left to
	// retire here, so the Tick's step frees no more room than this sees.
	if (auto next = removal(); next && configuration_fits(encode_membership(*next).size())) { return now_; }
	if (!transfer_ && witness_self() && handoff_target()) { return now_; }
	auto at = peers_.empty() ? maximum : heartbeat_deadline_;  // a leader with nobody to heartbeat sleeps
	// A deadline the last drive passed is done; one a frame's time passed since is due now.
	const auto driven = held_ ? driven_ : now_;
	auto later = [&](std::uint64_t base, std::uint64_t delay) {
		const auto due = delay > maximum - base ? maximum : base + delay;
		if (due > driven) { at = std::min(at, due); }
	};
	for (const auto& [id, answer] : answered_) { if (is_voter(id)) { later(answer, timing_.election_max); } }  // CheckQuorum
	if (transfer_) { later(transfer_->until, 0); if (!transfer_->sent) { later(timeout_after_, 0); } }
	for (const auto& [id, peer] : peers_) {
		later(peer.retry_after, 0);
		if (peer.snapshot_retry_clock) { later(*peer.snapshot_retry_clock, 1); }
		if (!peer.flights.empty()) { later(peer.flights.front().sent, timing_.rpc_timeout); }
		if (peer.snapshot) { later(peer.snapshot->active, timing_.snapshot_timeout); }
		if (peer.snapshot && peer.keepalive) { later(peer.keepalive->sent, timing_.heartbeat); }
	}
	return at;
}

inline bool Core::wakes(const Event& event) const {
	if (std::holds_alternative<Wake>(event)) { return true; }
	// A follower wakes on another member's (pre-)vote: its leader, if it still leads, hears
	// that member too and heartbeats; a leader that stepped down unheard (removed) does not.
	if (auto receive = std::get_if<Receive>(&event); receive && role_ == Role::Follower && receive->authenticated_peer != leader_ &&
		(std::holds_alternative<PreVoteRequest>(receive->message) || std::holds_alternative<VoteRequest>(receive->message))) {
		return true;
	}
	return role_ == Role::Leader && (std::holds_alternative<Receive>(event) || std::holds_alternative<Propose>(event) || std::holds_alternative<Read>(event) ||
		std::holds_alternative<ChangeMembership>(event) || std::holds_alternative<TransferLeadership>(event) || std::holds_alternative<PeerLimits>(event) ||
		std::holds_alternative<Repair>(event));
}

inline void Core::wake(Actions&) {
	resting_ = false;
	if (role_ == Role::Leader) {
		for (auto& [id, at] : answered_) { at = now_; }
		for (auto& [id, peer] : peers_) { peer.told = 0; }
		heartbeat_deadline_ = now_;
	} else {
		leader_contact_ = now_; reset_election(); acknowledge_at_ = now_;
	}
}

inline void Core::reacknowledge(bool stale, std::pair<Term, NodeId> followed, Actions& output) {
	if (role_ != Role::Follower || resting_ || !leader_ || std::pair{hard_.term, leader_} != followed) { acknowledge_at_ = maximum; return; }
	if (stale && acknowledge_at_ == maximum) { acknowledge_at_ = deadline(timing_.heartbeat); }  // its answer went with it
	if (now_ < acknowledge_at_ || busy()) { return; }
	acknowledge_at_ = deadline(timing_.heartbeat);
	output.emplace_back(Send{leader_, AppendResponse{hard_.term, token(), true, last_index(), last_index() + 1, 0}});
}

inline bool Core::leader_at_rest() const {
	if (!timing_.quiesce || !started_ || role_ != Role::Leader || busy() || !staged_.empty() || !reads_.empty() || transfer_ || peers_.empty() || witness_self()) { return false; }
	if (durable_.commit_index != last_index() || (log_term(last_index()) != hard_.term && !noop_deferred_)) { return false; }
	const auto& committed = committed_membership();
	if (committed != membership() || committed.leaving || !votes_in(committed, configuration_.local) || peers_.size() != replicas().size()) { return false; }
	for (const auto& [id, peer] : peers_) {
			if (!peer.flights.empty() || peer.snapshot || peer.requested || peer.keepalive || peer.blocked || peer.matched != last_index() || peer.told != durable_.commit_index) { return false; }
	}
	return true;
}

inline bool Core::clock(const Tick& tick) {
	if ((!held_ && tick.now < now_) || tick.election_delay < timing_.election_min || tick.election_delay > timing_.election_max) { return false; }
	now_ = std::max(now_, tick.now); election_delay_ = tick.election_delay; return true;
}

inline void Core::handle(Tick tick, Actions& output) {
	if (busy()) { lease_tick(tick, output); return; }
	if (!clock(tick)) { return; }
	if (started_) { drive(output, true); }
	if (!busy() && !staged_.empty()) { persist(StorageBatch{}, {}, output); }  // after drive's sends
}

inline void Core::drive(Actions& output, bool tick) {
	if (!started_ || busy() || resting_) { return; }
	driven_ = now_;
	if (role_ != Role::Leader) {
		expire_reads(output);
		if (tick) { ask_install(output); }
		// Campaigns require a separately admitted Tick. Slow persistence
		// must not start another election from its completion callback.
		if (!tick || now_ < election_deadline_ || hard_.term == maximum) { return; }
		if (!is_voter(configuration_.local)) { return; }  // learners and joiners never campaign
		if (quorum() == 1) {
			// Read leases: a restarted lone voter's own ballot waits out its guard, as others' votes
			// would. At term 0 it never answered a leader, so no lease rests on it: it leads at once.
			if (held_ && hard_.term && heard_from_leader()) { election_deadline_ = leader_contact_ + timing_.election_min; return; }
			campaign(output); return;
		}
		// Pre-vote first (Track C, D7): only a quorum of grants starts a campaign, so a
		// node that cannot win never raises the group's term.
		prevote_ = hard_.term + 1; prevotes_ = {configuration_.local}; reset_election();
		for (NodeId voter : voters()) {
			if (voter != configuration_.local) { output.emplace_back(Send{voter, PreVoteRequest{prevote_, last_index(), log_term(last_index())}}); }
		}
		return;
	}
	// CheckQuorum (Track C, D7): a leader whose voters have not answered within an
	// election timeout steps down.
	std::size_t answering = is_voter(configuration_.local);
	for (const auto& [id, at] : answered_) { answering += is_voter(id) && now_ - at < timing_.election_max; }
	if (answering < quorum()) { follower(0, output); return; }
	// D6: a transfer that has not ended in one election timeout aborts; proposals resume.
	// With read leases, one whose TimeoutNow left steps the leader down: a late one may still elect.
	if (transfer_ && now_ >= transfer_->until) {
		const bool left = transfer_->left; transfer_.reset();
		if (held_ && left) { follower(0, output); return; }
	}
	// A lost TimeoutNow is resent each heartbeat; the target acts once per token.
	if (transfer_ && now_ >= heartbeat_deadline_) { transfer_->sent = false; }
	// D9: a witness that leads hands leadership to a data voter.
	if (!transfer_ && witness_self()) {
		if (auto target = handoff_target()) { start_transfer(*target, output); }
	}
	// D4: a leader whose own removal committed steps down, transfer or not. D3: a
	// committed replacement's leaving voter is removed next, by whichever leader holds
	// the committed membership, so the replacement completes across leader changes.
	const auto& committed = committed_membership();
	// D4: a member whose removal committed is no longer replicated to.
	const auto keep = replicas();
	for (auto it = peers_.begin(); it != peers_.end();) {
		if (keep.contains(it->first)) { ++it; continue; }
		if (it->second.snapshot) { output.emplace_back(SnapshotReleased{it->first, it->second.snapshot->key, SnapshotReleaseReason::Removed}); }
		answered_.erase(it->first);
		it = peers_.erase(it);
	}
	// A leader whose own removal committed hands off first, then steps down once the
	// transfer ends or aborts (D4, D6).
	if (!votes_in(committed, configuration_.local) && committed == membership()) {
		if (!handed_off_) {
			handed_off_ = true;
			if (auto target = handoff_target()) { start_transfer(*target, output); }
		}
		if (!transfer_) { follower(0, output); return; }
	}
	// Only a Tick proposes it: its admission reserved the append; no other event's did.
	if (tick) {
		if (auto next = removal()) { propose_membership(0, *next, output); if (busy()) { return; } }
	}
	bool heartbeat = now_ >= heartbeat_deadline_;
	for (auto& [id, peer] : peers_) {
		if (peer.snapshot && peer.snapshot->phase == SnapshotPhase::AwaitSource && peer.snapshot->key.boundary != LogBoundary{base_index_, base_term_}) { release_snapshot(id, peer, SnapshotReleaseReason::Stale, output); }
		if (peer.snapshot && now_ - peer.snapshot->active >= timing_.snapshot_timeout) { release_snapshot(id, peer, SnapshotReleaseReason::TimedOut, output, true); }
		// A timed-out flight returns the peer to one flight at its verified progress, paced from the floor.
		if (!peer.flights.empty() && now_ - peer.flights.front().sent >= timing_.rpc_timeout) { peer.reset_flights(peer.flights.front().previous + 1); peer.frame = frame_floor; }
		if (peer.snapshot || (peer.flights.empty() && (heartbeat || peer.requested)) || peer.next <= last_index()) {
			auto probe = needed_probe(id);
			replicate(id, peer, output, probe);
		}
		if (heartbeat && !peer.flights.empty()) { lease_keepalive(id, peer, output); }
	}
	timeout_now(output);
	if (heartbeat) { heartbeat_deadline_ = deadline(timing_.heartbeat); }
}

}  // namespace kronuz::consensus

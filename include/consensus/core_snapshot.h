// Core's snapshots: a leader's image flights, local checkpoints and their capture, a follower's install, repair and install requests
#pragma once

#include "core.h"

namespace kronuz::consensus {

inline std::optional<SnapshotKey> Core::awaiting_snapshot(NodeId peer) const {
	auto found = peers_.find(peer);
	if (retiring_ || role_ != Role::Leader || found == peers_.end() || !found->second.snapshot || found->second.snapshot->phase != SnapshotPhase::AwaitSource) { return std::nullopt; }
	return found->second.snapshot->key;
}

inline bool Core::snapshot_active(NodeId peer, const SnapshotKey& key) const {
	auto found = peers_.find(peer);
	return !retiring_ && role_ == Role::Leader && hard_.term == durable_.term && found != peers_.end() && found->second.snapshot && found->second.snapshot->key == key;
}

inline bool Core::snapshot_sending(NodeId peer, const SnapshotKey& key) const {
	auto found = peers_.find(peer);
	return snapshot_active(peer, key) && found->second.snapshot->phase == SnapshotPhase::Sending;
}

inline std::optional<RetainedUsage> Core::retained_suffix(LogBoundary boundary) const {
	if (!boundary.index || !boundary.term || boundary.index < base_index_ || boundary.index >= maximum) { return std::nullopt; }
	if (!retains_suffix(boundary)) { return RetainedUsage{}; }
	return RetainedUsage{static_cast<std::size_t>(last_index() - boundary.index),
		entries_.suffix_bytes(static_cast<std::size_t>(boundary.index - base_index_))};
}

inline std::optional<RetainedUsage> Core::capture_usage(const LocalCheckpoint& request) const {
	if (checkpoint_rejection(request)) { return std::nullopt; }
	return retained_suffix({request.through, request.term});
}

inline std::optional<RetainedUsage> Core::capture_usage(const InstallPrepared& request) const {
	if (install_rejection(request)) { return std::nullopt; }
	return retained_suffix(request.boundary);
}

inline bool Core::retains_suffix(LogBoundary boundary) const {
	return boundary.index >= base_index_ && boundary.index <= last_index() && log_term(boundary.index) == boundary.term;
}

inline std::optional<Term> Core::term_at(Index index) const {
	if (index < base_index_ || index > last_index() || (index == 0 && base_index_ == 0)) { return std::nullopt; }
	return log_term(index);
}

inline const Entry& Core::FrozenCheckpoint::entry(std::size_t offset) const {
	validate(); if (offset >= count_) { throw std::out_of_range("frozen checkpoint offset"); }
	return owner_->core->log_entry(state_.base_index + offset + 1);
}

inline Core::FrozenCheckpoint::FrozenCheckpoint(const Core& owner, Token token, RecoveredState state, std::size_t count)
	: owner_(owner.capture_owner_), token_(token), state_(std::move(state)), count_(count) {}

inline void Core::FrozenCheckpoint::validate() const {
	auto* core = owner_ ? owner_->core : nullptr;
	if (!core || core->role_ == Role::Fenced ||
		!((core->pending_ && core->pending_->token == token_ && core->pending_->checkpoint) ||
		(core->install_ && core->install_->token == token_ && !core->install_->published))) {
		throw std::logic_error("stale frozen checkpoint capability");
	}
}

inline auto Core::step_capture(Event event) -> CapturedActions {
	if (!std::holds_alternative<LocalCheckpoint>(event) && !std::holds_alternative<InstallPrepared>(event)) {
		throw std::invalid_argument("frozen capture requires checkpoint transition");
	}
	capture_mode_ = true;
	struct ModeReset { bool& mode; ~ModeReset() { mode = false; } } reset{capture_mode_};
	auto actions = step(std::move(event));
	std::optional<FrozenCheckpoint> capture;
	if (captured_ && role_ != Role::Fenced) { capture.emplace(std::move(*captured_)); }
	captured_.reset();
	return {std::move(actions), std::move(capture)};
}

inline std::optional<InstallRejectReason> Core::install_rejection(const InstallPrepared& request) const {
	if (!started_ || busy()) { return InstallRejectReason::Busy; }
	if (request.request == 0 || request.prepared == 0 || request.authenticated_peer == configuration_.local || request.authenticated_peer == 0 ||
		request.cluster != configuration_.cluster || request.configuration != configuration_.configuration ||
		request.leader_term == 0 || request.boundary.index == 0 || request.boundary.index == maximum ||
		request.boundary.term == 0 || request.boundary.term > request.leader_term) { return InstallRejectReason::Invalid; }
	if (request.leader_term < hard_.term) { return InstallRejectReason::StaleTerm; }
	if (request.boundary.index <= durable_.commit_index && !(asked_by(request) && retains_suffix(request.boundary))) { return InstallRejectReason::CaughtUp; }
	// A joiner knows no founding membership, so an install must name its base (D5).
	const bool unnamed = !request.membership && configuration_.voters.empty();
	if (unnamed && (!retains_suffix(request.boundary) || membership_at(request.boundary.index).members.empty())) {
		return InstallRejectReason::Invalid;
	}
	return std::nullopt;
}

inline bool Core::asked_by(const InstallPrepared& request) const {
	return reinstall_ && reinstall_->leader == request.authenticated_peer && reinstall_->term == request.leader_term;
}

inline void Core::handle(InstallPrepared request, Actions& output) {
	auto rejection = install_rejection(request);
	if (rejection && *rejection != InstallRejectReason::CaughtUp) {
		output.emplace_back(InstallRejected{request.request, request.prepared, *rejection}); return;
	}
	auto next_hard = durable_;
	if (request.leader_term > next_hard.term) { next_hard.term = request.leader_term; next_hard.voted_for.reset(); }
	if (rejection) {
		Actions deferred; hard_ = next_hard; follower(request.authenticated_peer, deferred); leader_contact_ = now_;
		deferred.emplace_back(InstallRejected{request.request, request.prepared, InstallRejectReason::CaughtUp});
		if (hard_ != durable_) { persist(StorageBatch{hard_, std::nullopt}, std::move(deferred), output); }
		else { output = std::move(deferred); }
		return;
	}
	bool retain = retains_suffix(request.boundary);
	// A requested image at or below the commit index keeps the log above it and the index.
	next_hard.commit_index = std::max(durable_.commit_index, request.boundary.index);
	const RequestId reinstall = asked_by(request) ? reinstall_->request : 0;
	RecoveredState state{configuration_, next_hard, request.boundary.index, request.boundary.term, {}, request.boundary.index};
	// A joiner that retains its log below the entry naming its membership takes the
	// membership the request names (condition 16).
	Membership retained = membership_at(request.boundary.index);
	if (retain && retained.members.empty() && request.membership) { retained = *request.membership; }
	state.membership = retain_base_membership(retain ? std::optional<Membership>(retained) : request.membership);
	if (retain) {
		auto first = static_cast<std::size_t>(request.boundary.index - base_index_);
		if (!capture_mode_) {
		state.entries.reserve(entries_.size() - first);
		for (std::size_t i = first; i < entries_.size(); ++i) { state.entries.push_back(entries_[i]); }
	}
	}
	Actions deferred; hard_ = next_hard; follower(request.authenticated_peer, deferred); leader_contact_ = now_;
	auto id = token(); install_ = std::make_unique<PendingInstall>(PendingInstall{id, request.prepared, request.request, request.boundary, next_hard, std::move(deferred), retain});
	install_->membership = request.membership; install_->reinstall = reinstall;
	if (reinstall) { reinstall_.reset(); }  // the install owns the request from here
	if (capture_mode_) { captured_ = std::make_unique<FrozenCheckpoint>(FrozenCheckpoint(*this, id, state, retain ? entries_.size() - static_cast<std::size_t>(request.boundary.index - base_index_) : 0)); }
	output.emplace_back(PersistInstall{id, request.prepared, std::move(state)});
}

inline void Core::handle(InstallActivated completion, Actions& output) {
	if (!install_ || !install_->published || completion.token != install_->token) { return; }
	if (delivered_through_) { fence("snapshot activation precedes outstanding application completion", output); return; }
	auto operation = std::move(*install_); install_.reset(); applied_ = operation.boundary.index; reset_election();
	output.emplace_back(InstallCompleted{operation.request, operation.prepared, operation.boundary});
	// A requested image completes as a repair: the epoch advances, and the committed entries
	// after the boundary are delivered from this replica's own log.
	if (operation.reinstall) { ++epoch_; output.emplace_back(RepairCompleted{operation.reinstall, operation.boundary, epoch_}); }
	deliver(output);
}

inline void Core::handle(InstallActivationFailed failure, Actions& output) {
	if (install_ && install_->published && failure.token == install_->token) { fence(std::move(failure.error), output); }
}

inline void Core::release_snapshots(SnapshotReleaseReason reason, Actions& output) {
	for (const auto& [id, peer] : peers_) { if (peer.snapshot) { output.emplace_back(SnapshotReleased{id, peer.snapshot->key, reason}); } }
}

inline void Core::release_snapshot(NodeId id, Peer& peer, SnapshotReleaseReason reason, Actions& output, bool probe) {
	auto key = peer.snapshot->key; output.emplace_back(SnapshotReleased{id, key, reason}); peer.snapshot.reset();
	peer.keepalive.reset();
	// The peer answered for a whole image; a failed or stale transfer still owes it one.
	// CaughtUp means it no longer asked, so that image is not its one at this base.
	if (reason == SnapshotReleaseReason::CaughtUp || reason == SnapshotReleaseReason::Rejected) { peer.requested = false; }
	if (reason == SnapshotReleaseReason::Rejected) { peer.imaged = key.boundary.index; }
	peer.retry_after = deadline(timing_.rpc_timeout); peer.snapshot_retry_clock = now_;
	if (probe) { peer.next = std::max(peer.matched + 1, key.boundary.index + 1); peer.lacks_base = false; }
}

inline void Core::handle(SnapshotSourceReady ready, Actions& output) {
	if (busy() || role_ != Role::Leader || !valid_snapshot_key(ready.key)) { return; }
	auto found = peers_.find(ready.peer); if (found == peers_.end()) { return; } auto& peer = found->second;
	if (!peer.snapshot || peer.snapshot->key != ready.key || peer.snapshot->phase != SnapshotPhase::AwaitSource || ready.key.leader_term != durable_.term) { return; }
	if (ready.key.boundary != LogBoundary{base_index_, base_term_}) { release_snapshot(ready.peer, peer, SnapshotReleaseReason::Stale, output); return; }
	peer.snapshot->phase = SnapshotPhase::Sending; peer.snapshot->active = now_; output.emplace_back(SnapshotTransmit{ready.peer, ready.key});
}

inline void Core::handle(SnapshotTransferFailed failure, Actions& output) {
	if (busy() || role_ != Role::Leader || !valid_snapshot_key(failure.key)) { return; }
	auto found = peers_.find(failure.peer); if (found == peers_.end() || !found->second.snapshot || found->second.snapshot->key != failure.key) { return; }
	bool probe = found->second.snapshot->phase == SnapshotPhase::Sending;
	release_snapshot(failure.peer, found->second, SnapshotReleaseReason::Unavailable, output, probe);
}

inline void Core::handle(SnapshotProgress progress, Actions&) {
	if (role_ != Role::Leader) { return; }
	auto found = peers_.find(progress.peer);
	if (found != peers_.end() && found->second.snapshot && found->second.snapshot->key == progress.key) { found->second.snapshot->active = now_; }
}

inline std::optional<RejectReason> Core::checkpoint_rejection(const LocalCheckpoint& request) const {
	if (!started_ || busy() || reinstall_) { return RejectReason::Busy; }
	if (request.capture == 0 || request.epoch != epoch_ || request.cluster != configuration_.cluster || request.configuration != configuration_.configuration ||
		request.through <= base_index_ || request.through > applied_ || applied_ > durable_.commit_index ||
		(witness_self() && request.through > witness_bound_) ||
		log_term(request.through) != request.term || membership_at(request.through).members.empty()) {
		// A joiner cannot checkpoint below the entry that first names its membership.
		return RejectReason::InvalidCheckpoint;
	}
	for (const auto& [id, peer] : peers_) {
		if (peer.snapshot && peer.snapshot->phase == SnapshotPhase::Sending && request.through > peer.snapshot->key.boundary.index) { return RejectReason::Busy; }
	}
	return std::nullopt;
}

inline void Core::handle(LocalCheckpoint request, Actions& output) {
	if (auto rejection = checkpoint_rejection(request)) {
		output.emplace_back(Reject{request.request, *rejection}); return;
	}
	RecoveredState state{configuration_, durable_, request.through, request.term, {}, request.through};
	state.membership = retain_base_membership(membership_at(request.through));
	auto first = static_cast<std::size_t>(request.through - base_index_);
	if (!capture_mode_) {
		state.entries.reserve(entries_.size() - first);
		for (std::size_t i = first; i < entries_.size(); ++i) { state.entries.push_back(entries_[i]); }
	}
	auto id = token();
	Actions deferred; deferred.emplace_back(CheckpointPublished{request.request, request.through});
	pending_.emplace(Pending{id, durable_, std::move(deferred), false, std::pair{request.through, request.term}});
	if (capture_mode_) { captured_ = std::make_unique<FrozenCheckpoint>(FrozenCheckpoint(*this, id, state, entries_.size() - first)); }
	output.emplace_back(PersistCheckpoint{id, request.capture, std::move(state)});
}

inline void Core::handle(Repair request, Actions& output) {
	auto reject = [&](RejectReason reason) { output.emplace_back(Reject{request.request, reason}); };
	if (!started_ || busy() || delivered_through_) { reject(RejectReason::Busy); return; }
	if (reinstall_) { reject(RejectReason::Busy); return; }  // a pending install request owns the state
	if (role_ == Role::Leader && voter_count(membership()) > 1) { reject(RejectReason::LeaderMustTransfer); return; }
	const auto b = request.boundary;
	if (b.index < base_index_ || b.index > durable_.commit_index || (b.index == base_index_ ? b.term != base_term_ : log_term(b.index) != b.term)) {
		reject(RejectReason::InvalidRepair);
		return;
	}
	applied_ = b.index; ++epoch_;
	output.emplace_back(RepairCompleted{request.request, b, epoch_});
	deliver(output);
}

inline void Core::handle(RequestInstall request, Actions& output) {
	auto reject = [&](RejectReason reason) { output.emplace_back(Reject{request.request, reason}); };
	if (!started_ || busy() || delivered_through_ || reinstall_) { reject(RejectReason::Busy); return; }
	if (role_ == Role::Leader) { reject(RejectReason::LeaderMustTransfer); return; }
	if (witness_self()) { reject(RejectReason::InvalidRepair); return; }
	if (role_ != Role::Follower || !leader_) { reject(RejectReason::NotLeader); return; }
	if (resting_) { wake(output); }
	reinstall_ = std::make_unique<Reinstall>(Reinstall{request.request, leader_, hard_.term, token(), now_, now_});
	output.emplace_back(Send{leader_, InstallRequest{hard_.term, reinstall_->token, base_boundary()}});
}

inline void Core::drop_install(RejectReason reason, Actions& output) {
	output.emplace_back(Reject{reinstall_->request, reason}); reinstall_.reset();
}

inline std::uint64_t Core::install_deadline() const {
	if (!reinstall_) { return maximum; }
	auto after = [](std::uint64_t base, std::uint64_t delay) { return delay > maximum - base ? maximum : base + delay; };
	const auto& r = *reinstall_;
	return r.started ? after(r.since, timing_.snapshot_timeout) : std::min(after(r.sent, timing_.heartbeat), after(r.since, timing_.election_max));
}

inline void Core::ask_install(Actions& output) {
	if (!reinstall_ || now_ < install_deadline()) { return; }
	auto& r = *reinstall_;
	if (r.started) { r.started = false; r.since = now_; }
	else if (now_ - r.since >= timing_.election_max) { drop_install(RejectReason::NotLeader, output); deliver(output); return; }
	r.sent = now_;
	output.emplace_back(Send{r.leader, InstallRequest{r.term, r.token, base_boundary()}});
}

inline void Core::receive_message(NodeId source, InstallRequest request, StorageBatch&, Actions& output) {
	auto answer = [&](InstallRequestReply result, NodeId leader = 0) {
		output.emplace_back(Send{source, InstallRequestResponse{hard_.term, request.request, result, leader}});
	};
	// A witness that leads holds no image and is handing off (D9).
	if (role_ != Role::Leader || request.term != hard_.term || witness_self()) { answer(InstallRequestReply::NotLeader, role_ == Role::Leader && witness_self() ? 0 : leader_); return; }
	auto member = find_member(membership(), source);
	auto found = peers_.find(source);
	if (!member || member->role == MemberRole::Witness || found == peers_.end()) { answer(InstallRequestReply::NotMember); return; }
	auto& peer = found->second;
	if (peer.snapshot || peer.requested) { answer(InstallRequestReply::InFlight); return; }
	if (!base_index_ || request.base.index > base_index_ || peer.imaged == base_index_) { answer(InstallRequestReply::Current); return; }
	peer.requested = true;
	answer(InstallRequestReply::Started);
	if (peer.flights.empty()) { replicate(source, peer, output, needed_probe(source)); }
}

inline void Core::receive_message(NodeId source, InstallRequestResponse response, StorageBatch&, Actions& output) {
	if (!reinstall_ || response.request != reinstall_->token || source != reinstall_->leader || response.term != reinstall_->term) { return; }
	switch (response.result) {
	case InstallRequestReply::Started: case InstallRequestReply::InFlight: reinstall_->started = true; reinstall_->since = now_; return;
	case InstallRequestReply::Current: drop_install(RejectReason::Current, output); return;
	case InstallRequestReply::NotLeader: drop_install(RejectReason::NotLeader, output); return;
	case InstallRequestReply::NotMember: drop_install(RejectReason::InvalidRepair, output); return;
	}
}

inline void Core::receive_message(NodeId source, SnapshotResponse response, StorageBatch&, Actions& output) {
	if (role_ != Role::Leader || response.term != hard_.term || response.key.leader_term != durable_.term) { return; }
	answered_[source] = now_;
	auto found = peers_.find(source);
	if (found == peers_.end()) { return; }
	auto& peer = found->second;
	if (!peer.snapshot || peer.snapshot->phase != SnapshotPhase::Sending || peer.snapshot->key != response.key) { return; }
	if (response.result == SnapshotReply::Installed) {
		auto boundary = peer.snapshot->key.boundary;
		output.emplace_back(SnapshotReleased{source, response.key, SnapshotReleaseReason::Installed}); peer.snapshot.reset();
		peer.keepalive.reset(); peer.flights.clear(); peer.window = 0;
		peer.matched = std::max(peer.matched, boundary.index); peer.next = peer.matched + 1; peer.retry_after = 0; peer.snapshot_retry_clock.reset(); peer.lacks_base = false;
		peer.requested = false; peer.imaged = boundary.index;
		replicate(source, peer, output, needed_probe(source));
	} else { release_snapshot(source, peer, response.result == SnapshotReply::CaughtUp ? SnapshotReleaseReason::CaughtUp : SnapshotReleaseReason::Rejected, output, response.result == SnapshotReply::CaughtUp); }
}

}  // namespace kronuz::consensus

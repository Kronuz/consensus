// Core's elections: pre-votes and votes, following and leading, the lazy NoOp and leadership transfer
#pragma once

#include "core.h"

namespace kronuz::consensus {

inline NodeId Core::leader_node() const {
	if (!leader_) { return 0; }
	auto member = find_member(membership(), leader_);
	return member ? member->node : leader_;
}

inline void Core::handle(LeaderGone gone, Actions& output) {
	if (!started_ || role_ != Role::Follower || gone.node == 0 || leader_node() != gone.node) { return; }
	leader_lost(output);
}

inline void Core::leader_lost(Actions& output) {
	if (held_) { follower(0, output); return; }
	follower(0, output); leader_contact_ = 0;
}

inline void Core::follower(NodeId leader, Actions& deferred) {
	if (role_ != Role::Follower || leader_ != leader) { deferred.emplace_back(RoleChanged{Role::Follower, hard_.term, leader}); }
	if (held_ && role_ == Role::Leader) { leader_contact_ = now_; }  // a leader's vote guard outlives its leadership
	if (reinstall_ && (reinstall_->leader != leader || reinstall_->term != hard_.term)) { drop_install(RejectReason::NotLeader, deferred); }
	release_snapshots(SnapshotReleaseReason::LeadershipLost, deferred);
	drop_staged(RejectReason::NotLeader, deferred);
	role_ = Role::Follower; leader_ = leader; peers_.clear(); grants_.clear(); prevote_ = 0; prevotes_.clear(); answered_.clear(); transfer_.reset(); resting_ = false;
	noop_deferred_ = false;
	for (const auto& read : reads_) { refuse(read, ReadIndexReply::NotLeader, deferred); }
	reads_.clear(); reset_election();
	// A forwarded read stands only while its term and leader do.
	std::erase_if(forwarded_, [&](const ForwardedRead& read) {
		if (read.term == hard_.term && read.leader == leader) { return false; }
		deferred.emplace_back(Reject{read.request, RejectReason::NotLeader}); return true;
	});
}

inline bool Core::lone_voter() const {
	auto self = find_member(membership(), configuration_.local);
	return self && self->role == MemberRole::Voter && voter_count(membership()) == 1;
}

inline void Core::handle(TransferLeadership request, Actions& output) {
	auto reject = [&](RejectReason reason) { output.emplace_back(Reject{request.request, reason}); };
	if (busy() || transfer_) { reject(RejectReason::Busy); return; }
	if (!started_ || role_ != Role::Leader) { reject(RejectReason::NotLeader); return; }
	auto target = find_member(membership(), request.target);
	if (request.target == configuration_.local || !target || target->role != MemberRole::Voter || !peers_.contains(request.target)) {
		reject(RejectReason::InvalidTarget); return;
	}
	start_transfer(request.target, output);
}

inline void Core::start_transfer(NodeId target, Actions& output) {
	transfer_ = std::make_unique<Transfer>(Transfer{target, token(), deadline(timing_.election_max)});
	auto& peer = peers_.at(target);
	if (peer.next <= last_index()) { replicate(target, peer, output, needed_probe(target)); }
	timeout_now(output);
}

inline std::optional<NodeId> Core::handoff_target() const {
	std::optional<NodeId> best; Index matched = 0;
	for (const auto& [id, peer] : peers_) {
		auto member = find_member(membership(), id);
		auto answer = answered_.find(id);
		const bool live = answer != answered_.end() && now_ - answer->second < timing_.election_max && answer->second > leadership_start_;
		if (member && member->role == MemberRole::Voter && live && (!best || peer.matched > matched)) { best = id; matched = peer.matched; }
	}
	return best;
}

inline bool Core::witness_self() const {
	auto self = find_member(membership(), configuration_.local);
	return self && self->role == MemberRole::Witness;
}

inline void Core::timeout_now(Actions& output) {
	if (!transfer_ || transfer_->sent || role_ != Role::Leader) { return; }
	auto found = peers_.find(transfer_->target);
	if (found == peers_.end() || found->second.matched != last_index()) { return; }
	// Read leases: the transferred vote skips every guard, so it waits out the leases granted.
	if (now_ < timeout_after_) { return; }
	transfer_->sent = transfer_->left = true;
	output.emplace_back(Send{transfer_->target, TimeoutNow{hard_.term, last_index(), transfer_->token}});
}

inline void Core::handle(AppendNoOp request, Actions& output) {
	auto reject = [&](RejectReason reason) { output.emplace_back(Reject{request.request, reason}); };
	if (busy()) { reject(RejectReason::Busy); return; }
	if (!started_ || role_ != Role::Leader || witness_self()) { reject(RejectReason::NotLeader); return; }
	if (!noop_deferred_) { reject(RejectReason::Current); return; }
	Actions deferred; deferred.emplace_back(ProposalPlaced{request.request, hard_.term, last_index() + 1});
	if (!append_noop(std::move(deferred), output)) { reject(RejectReason::LogFull); return; }
	if (resting_) { wake(output); }  // at rest it replicates nothing: its learners need the NoOp
}

inline void Core::answer_prevote(NodeId source, const PreVoteRequest& request, Actions& output) {
	bool grant = request.term > hard_.term && !heard_from_leader() && log_up_to_date(request.last_index, request.last_term);
	output.emplace_back(Send{source, PreVoteResponse{hard_.term, request.term, grant}});
}

inline bool Core::log_up_to_date(Index index, Term term) const {
	return term > log_term(last_index()) || (term == log_term(last_index()) && index >= last_index());
}

inline bool Core::heard_from_leader() const {
	if (held_) { return role_ == Role::Leader || now_ - leader_contact_ < timing_.election_min; }
	return role_ == Role::Leader || (role_ == Role::Follower && leader_ != 0 && now_ - leader_contact_ < timing_.election_min);
}

inline void Core::receive_message(NodeId source, VoteRequest request, StorageBatch&, Actions& output) {
	bool grant = request.term == hard_.term && (!hard_.voted_for || *hard_.voted_for == source) && log_up_to_date(request.last_index, request.last_term);
	if (grant) { hard_.voted_for = source; reset_election(); }
	output.emplace_back(Send{source, VoteResponse{hard_.term, grant}});
}

inline void Core::receive_message(NodeId source, TimeoutNow request, StorageBatch&, Actions&) {
	auto self = find_member(membership(), configuration_.local);
	if (request.term != hard_.term || role_ != Role::Follower || leader_ != source || request.last_index != last_index() ||
		!self || self->role != MemberRole::Voter || acted_timeout_ == std::pair{source, request.token}) { return; }
	acted_timeout_ = {source, request.token}; timed_out_ = true;
}

inline void Core::receive_message(NodeId source, PreVoteResponse response, StorageBatch&, Actions& output) {
	if (!prevote_ || response.request_term != prevote_ || !response.granted || role_ == Role::Leader || !is_voter(source)) { return; }
	prevotes_.insert(source);  // handle(Receive) campaigns once the quorum is in and nothing persists
}

inline void Core::receive_message(NodeId source, VoteResponse response, StorageBatch&, Actions& output) {
	if (response.term != hard_.term || role_ != Role::Candidate || !response.granted || !is_voter(source)) { return; }
	grants_.insert(source);
	if (grants_.size() >= quorum()) { become_leader(output); }
}

inline void Core::campaign(Actions& output, bool transfer) {
	++hard_.term; hard_.voted_for = configuration_.local; prevote_ = 0; prevotes_.clear();
	role_ = Role::Candidate; leader_ = 0; grants_ = {configuration_.local}; resting_ = false; reset_election();
	Actions deferred; deferred.emplace_back(RoleChanged{role_, hard_.term, 0});
	if (reinstall_) { drop_install(RejectReason::NotLeader, deferred); }
	for (const auto& read : forwarded_) { deferred.emplace_back(Reject{read.request, RejectReason::NotLeader}); }
	forwarded_.clear();
	for (NodeId voter : voters()) {
		if (voter != configuration_.local) { deferred.emplace_back(Send{voter, VoteRequest{hard_.term, last_index(), log_term(last_index()), transfer}}); }
	}
	persist(StorageBatch{hard_, std::nullopt}, std::move(deferred), output, quorum() == 1);
}

inline void Core::become_leader(Actions& output) {
	if (busy()) { throw std::logic_error("leader election before vote persistence"); }
	if (last_index() >= maximum - 1 || entries_.charged_entries() >= std::min(limits_in_force().log_entries, retained_.log_entries)) {
		follower(0, output); return; // Control reserve exhausted: fail closed.
	}
	lead();
	// Condition (1): it leads at once, NoOp deferred.
	if (defers_noop(durable_.commit_index, last_index())) {
		noop_deferred_ = true; output.emplace_back(RoleChanged{role_, hard_.term, leader_}); return;
	}
	Actions deferred; deferred.emplace_back(RoleChanged{role_, hard_.term, leader_});
	append_noop(std::move(deferred), output);
}

inline bool Core::append_noop(Actions deferred, Actions& output) {
	if (last_index() >= maximum - 1 || entries_.charged_entries() >= std::min(limits_in_force().log_entries, retained_.log_entries)) { return false; }
	noop_deferred_ = false;
	Entry noop{last_index() + 1, hard_.term, EntryKind::NoOp, {}}; entries_.push_back(noop);
	persist(StorageBatch{std::nullopt, LogMutation{noop.index, {noop}}}, std::move(deferred), output);
	return true;
}

inline void Core::lead() {
	role_ = Role::Leader; leader_ = configuration_.local; peers_.clear(); grants_.clear(); answered_.clear(); transfer_.reset();
	leadership_start_ = now_; handed_off_ = false; resting_ = false; timeout_after_ = 0;
	for (NodeId replica : replicas()) {
		peers_.emplace(replica, Peer{last_index() + 1, 0, {}});
		if (is_voter(replica)) { answered_[replica] = now_; }
	}
	heartbeat_deadline_ = now_;
}

}  // namespace kronuz::consensus

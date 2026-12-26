// Core's read leases (docs/mechanisms/read-lease.md): the leader's lease and grants, the follower's ring and staircase, and the lease step
#pragma once

#include "core.h"

namespace kronuz::consensus {

inline std::uint64_t Core::lease_until(Index applied) const {
	if (retiring_ || !held_) { return 0; }
	if (role_ == Role::Leader) {
		auto lease = leader_lease();
		return lease && applied >= lease->index ? lease->until : 0;
	}
	if (role_ != Role::Follower || held_->term != hard_.term || held_->leader != leader_ || !leader_) { return 0; }
	// The staircase's last entry at or below `applied` holds the latest end among them.
	const auto& entries = held_->entries;
	auto it = std::upper_bound(entries.begin(), entries.end(), applied, [](Index a, const LeaseEntry& e) { return a < e.index; });
	return it == entries.begin() || std::prev(it)->until <= now_ ? 0 : std::prev(it)->until;
}

inline auto Core::lease_step(const Receive& receive) -> LeaseStep {
	LeaseStep result;
	if (!held_ || !started_ || retiring_ || role_ == Role::Fenced || install_ || !receive.more.empty() ||
		receive.authenticated_peer == configuration_.local || receive.authenticated_peer == 0) { return result; }
	if (!retained_detail::receive_usage(receive, retained_) || !std::visit([&](const auto& message) { return valid(message); }, receive.message)) { return result; }
	try {
		now_ = std::max(now_, receive.at);
		if (auto request = std::get_if<AppendRequest>(&receive.message)) { result.done = lease_append(receive.authenticated_peer, *request, result.actions); }
		else if (auto response = std::get_if<AppendResponse>(&receive.message); response && role_ == Role::Leader && response->term == hard_.term) {
			result.done = credit_answer(receive.authenticated_peer, *response);
			ready_reads(result.actions);
		}
		else if (!resting_ && storage_free(receive.message)) { step_storage_free(receive.authenticated_peer, receive.message, result.actions); result.done = true; }
	}
	catch (const std::exception& error) { fence(error.what(), result.actions); }
	return result;
}

inline Actions Core::lease_tick(Tick tick) {
	Actions output;
	if (retiring_ || role_ == Role::Fenced) { return output; }
	try { lease_tick(tick, output); }
	catch (const std::exception& error) { fence(error.what(), output); }
	return output;
}

inline std::uint64_t Core::lease_length() const {
	const auto span = timing_.election_min - lease_rounding, up = million + timing_.lease_drift, down = million - timing_.lease_drift;
	return span / up * down + span % up * down / up;
}

inline auto Core::leader_lease() const -> std::optional<LeaderLease> {
	if (!held_ || !start_ || role_ != Role::Leader || transfer_ || !reads_at_commit()) { return std::nullopt; }
	std::array<std::pair<std::uint64_t, Index>, 32> anchors; std::size_t count = 0;
	if (is_voter(configuration_.local)) { anchors[count++] = {now_, durable_.commit_index}; }
	for (const auto& [id, peer] : peers_) {
		if (peer.anchor && count < anchors.size() && is_voter(id)) { anchors[count++] = *peer.anchor; }
	}
	const auto q = quorum();
	if (count < q) { return std::nullopt; }
	std::nth_element(anchors.begin(), anchors.begin() + std::ptrdiff_t(q - 1), anchors.begin() + std::ptrdiff_t(count), std::greater<>());
	const auto [anchor, index] = anchors[q - 1];
	const auto until = anchor + lease_length();
	if (until <= now_) { return std::nullopt; }
	return LeaderLease{until, index, anchor};
}

inline LeaseGrant Core::grant(const Peer& peer) {
	if (!held_ || !start_ || !peer.echo) { return {}; }
	auto lease = leader_lease();
	if (!lease) { return {peer.echo, 0, 0}; }
	timeout_after_ = std::max(timeout_after_, lease->anchor + timing_.election_min - lease_rounding);
	return {peer.echo, lease->until - now_, lease->index};
}

inline void Core::credit(Peer& peer, const Flight& flight) {
	if (!flight.recorded) { return; }
	const std::pair anchor{flight.sent, flight.commit};
	if (!peer.anchor || *peer.anchor < anchor) { peer.anchor = anchor; }
}

inline auto Core::follower_lease() -> FollowerLease& {
	auto& lease = *held_;
	if (lease.term != hard_.term || lease.leader != leader_) {
		lease.term = hard_.term; lease.leader = leader_; lease.ring = {}; lease.next = 0; lease.newest.clear(); lease.entries.clear();
	}
	return lease;
}

inline void Core::take_grant(const AppendRequest& request) {
	auto& lease = follower_lease();
	const auto& g = request.lease;
	if (!request.start || !g.echo || g.remaining <= lease_rounding) { return; }
	const auto remaining = std::min(g.remaining, lease_length());  // never past this member's own bound
	auto answer = std::find_if(lease.ring.begin(), lease.ring.end(), [&](const LeaseAnswer& a) { return a.rpc == g.echo && a.start == request.start; });
	if (answer == lease.ring.end()) { return; }
	const auto until = answer->at > maximum - remaining ? maximum - lease_rounding : answer->at + remaining - lease_rounding;
	if (until <= now_) { return; }
	auto& entries = lease.entries;
	std::erase_if(entries, [&](const LeaseEntry& e) { return e.until <= now_; });
	// Dominated: an entry at or below its index ends at or after it. Those it dominates are
	// the run from its index whose ends are at or before its own.
	auto after = std::upper_bound(entries.begin(), entries.end(), g.index, [](Index i, const LeaseEntry& e) { return i < e.index; });
	if (after != entries.begin() && std::prev(after)->until >= until) { return; }
	auto first = std::lower_bound(entries.begin(), entries.end(), g.index, [](const LeaseEntry& e, Index i) { return e.index < i; });
	auto last = first;
	while (last != entries.end() && last->until <= until) { ++last; }
	entries.insert(entries.erase(first, last), LeaseEntry{g.index, until});
}

inline bool Core::record_answer(const AppendRequest& request) {
	if (!held_) { return false; }
	auto& lease = follower_lease();
	auto seen = std::find_if(lease.newest.begin(), lease.newest.end(), [&](const auto& n) { return n.first == request.start; });
	if (seen != lease.newest.end() && request.rpc <= seen->second) { return false; }
	if (seen == lease.newest.end()) { lease.newest.emplace_back(request.start, request.rpc); } else { seen->second = request.rpc; }
	lease.ring[lease.next++ % lease_ring] = LeaseAnswer{request.start, request.rpc, now_};
	return true;
}

inline bool Core::lease_append(NodeId source, const AppendRequest& request, Actions& output) {
	if (role_ != Role::Follower || source != leader_ || request.term != hard_.term || hard_.term != durable_.term) { return false; }
	follower(source, output); leader_contact_ = now_;
	take_grant(request);
	auto answer = [&](AppendResponse response) {
		response.start = request.start;
		if (record_answer(request)) { output.emplace_back(Send{source, std::move(response)}); }
	};
	if (base_index_ && (request.previous < base_index_ || (request.previous == base_index_ && request.previous_term != base_term_))) {
		if (request.entries.empty()) { answer(AppendResponse{hard_.term, request.rpc, false, 0, base_index_ + 1, request.read_probe, LogBoundary{base_index_, base_term_}}); }
		return request.entries.empty();
	}
	if (request.previous > last_index() || log_term(request.previous) != request.previous_term) {
		if (request.entries.empty()) { answer(AppendResponse{hard_.term, request.rpc, false, 0, request.previous > last_index() ? last_index() + 1 : request.previous, request.read_probe}); }
		return false;
	}
	std::size_t present = 0;
	while (present < request.entries.size() && request.entries[present].index <= last_index() && log_entry(request.entries[present].index) == request.entries[present]) { ++present; }
	const Index verified = request.previous + present, matched = std::min(verified, durable_last());
	answer(AppendResponse{hard_.term, request.rpc, true, matched, matched + 1, request.read_probe});
	return present == request.entries.size() && matched == verified && std::min(request.commit, verified) <= hard_.commit_index &&
		(!witness_self() || std::min({request.data_matched, verified, request.commit}) == witness_bound_);
}

inline bool Core::storage_free(const Message& message) const {
	if (std::holds_alternative<PreVoteRequest>(message)) { return true; }
	if (auto request = std::get_if<ReadIndexRequest>(&message)) { return request->term <= hard_.term; }
	if (auto response = std::get_if<ReadIndexResponse>(&message)) { return response->term <= hard_.term; }
	return false;
}

inline void Core::step_storage_free(NodeId source, const Message& message, Actions& output) {
	StorageBatch unused;
	if (auto request = std::get_if<PreVoteRequest>(&message)) { answer_prevote(source, *request, output); return; }
	if (auto request = std::get_if<ReadIndexRequest>(&message)) { receive_message(source, *request, unused, output); }
	if (auto response = std::get_if<ReadIndexResponse>(&message)) { receive_message(source, *response, unused, output); }
	ready_reads(output);
}

inline void Core::lease_keepalive(NodeId id, Peer& peer, Actions& output) {
	if (!held_ || (!peer.snapshot && !peer.flights.empty() && now_ - peer.flights.back().sent < timing_.heartbeat)) { return; }
	keepalive(id, peer, output);
}

inline void Core::lease_heartbeat(Actions& output) {
	if (!held_ || !started_ || role_ != Role::Leader || install_ || now_ < heartbeat_deadline_) { return; }
	for (auto& [id, peer] : peers_) { lease_keepalive(id, peer, output); }
	heartbeat_deadline_ = deadline(timing_.heartbeat);
}

}  // namespace kronuz::consensus

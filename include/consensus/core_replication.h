// Core's replication as leader: appends to each peer, their pacing and answers, and the commit index
#pragma once

#include "core.h"

namespace kronuz::consensus {

inline void Core::pace(Peer& peer, const Flight& flight) const {
	if (!flight.bytes) { return; }
	const auto took = now_ - flight.sent, target = frame_target();
	if (took > target) { peer.frame = std::max(frame_floor, flight.bytes * target / took); }
	else if (2 * took <= target && 2 * flight.bytes >= peer.frame) { peer.frame = std::min<std::uint64_t>(2 * peer.frame, limits_.rpc_bytes); }
}

inline bool Core::credit_answer(NodeId source, const AppendResponse& response) {
	answered_[source] = now_;
	auto found = peers_.find(source);
	if (found == peers_.end()) { return true; }
	auto& peer = found->second;
	// Read leases: an rpc of this start, answered in this term (docs/mechanisms/read-lease.md).
	const bool ours = held_ && start_ && response.start == start_;
	if (ours) { peer.echo = std::max(peer.echo, response.rpc); }
	// An answer of this term echoing this start, a success or a refusal, answers a frame sent
	// after its probe; another start's tokens restart, so its probe names no read here.
	if (response.start == start_) { acknowledge_read(source, response.read_probe); }
	// Preserve a keepalive's send time across replies so fixed-time callbacks cannot
	// turn independent snapshot contact into an immediate request loop.
	if (peer.keepalive && peer.keepalive->rpc == response.rpc) { if (ours) { credit(peer, *peer.keepalive); } return true; }
	auto at = std::find_if(peer.flights.begin(), peer.flights.end(), [&](const Flight& f) { return f.rpc == response.rpc; });
	// A superseded flight's success in this term still proves the follower holds this
	// log through `matched` (log matching); a late failure is stale.
	if (at == peer.flights.end()) { return !response.success || peer.snapshot || response.matched > last_index() || (held_ && !response.read_probe && response.matched <= peer.matched); }
	if (ours) { credit(peer, *at); }
	return response.read_probe != at->read_probe || (response.success && response.matched != at->through);
}

inline void Core::receive_answer(NodeId source, const AppendResponse& response, Actions& output) {
	if (role_ != Role::Leader || response.term != hard_.term || credit_answer(source, response)) { return; }
	auto& peer = peers_.find(source)->second;
	auto at = std::find_if(peer.flights.begin(), peer.flights.end(), [&](const Flight& f) { return f.rpc == response.rpc; });
	if (at == peer.flights.end()) {
		// Quiescence: unprompted, it may be a woken follower's, whose timer now runs; the
		// leader rests again only on its answer to a frame sent after this one arrived.
		peer.told = 0; peer.woke = next_token_;
		if (response.matched <= peer.matched) { return; }
		acknowledge(source, peer, response.matched, output);
	} else if (response.success) {
		pace(peer, *at);
		if (at->rpc > peer.woke) { peer.told = std::max(peer.told, at->commit); }
		acknowledge(source, peer, response.matched, output);
	} else {
		auto flight = *at;
		// A stale failure cannot reach this path. Durable peers cannot lose a
		// matched prefix on restart; never rewind below verified progress.
		peer.next = flight.previous + 1;  // where this flight started, not the pipeline's tip
		auto previous_next = peer.next;
		if (response.compacted && response.compacted->index >= base_index_) {
			auto boundary = *response.compacted;
			if (boundary.index > last_index() || log_term(boundary.index) != boundary.term) {
				throw std::runtime_error("compacted peer boundary conflicts with leader log");
			}
			// This selects a prefix to verify in a new RPC; it is not an ACK.
			peer.next = std::max(peer.matched + 1, boundary.index + 1);
		} else {
			peer.next = std::max(peer.matched + 1, std::min(response.next_hint, peer.next > 1 ? peer.next - 1 : 1));
		}
		peer.lacks_base = peer.next <= base_index_;
		// Capacity rejection or an unusable hint must not form an immediate
		// request/response loop. Retry on a later monotonic tick.
		peer.retry_after = peer.next < previous_next ? 0 : deadline(timing_.rpc_timeout);
		peer.reset_flights(peer.next);  // later flights carry a failed prefix
	}
	auto needed = needed_probe(source);
	if (peer.next <= last_index() || needed || peer.requested) {
		replicate(source, peer, output, needed);
	}
}

inline void Core::acknowledge(NodeId source, Peer& peer, Index matched, Actions& output) {
	peer.matched = std::max(peer.matched, matched);
	while (!peer.flights.empty() && peer.flights.front().through <= peer.matched) { peer.window -= peer.flights.front().bytes; peer.flights.erase(peer.flights.begin()); }
	peer.next = std::max(peer.next, peer.matched + 1);
	if (peer.flights.empty() || peer.flights.front().previous <= peer.matched) { peer.verified = true; }
	if (!peer.blocked) { peer.retry_after = 0; }
	if (transfer_ && transfer_->target == source) { timeout_now(output); }
}

inline void Core::keepalive(NodeId id, Peer& peer, Actions& output) {
	if (peer.keepalive && now_ - peer.keepalive->sent < timing_.heartbeat) { return; }
	const auto probe = needed_probe(id);
	auto rpc = token(); peer.keepalive = Flight{rpc, 0, 0, probe, now_, true, recording(), 0, durable_.commit_index};
	output.emplace_back(Send{id, AppendRequest{hard_.term, rpc, 0, 0, 0, probe, {}, 0, start_, grant(peer)}});
}

inline void Core::replicate(NodeId id, Peer& peer, Actions& output, Token probe) {
	if (peer.snapshot) { keepalive(id, peer, output); return; }
	if (now_ < peer.retry_after || (peer.snapshot_retry_clock && now_ <= *peer.snapshot_retry_clock)) { return; }
	// D15: more flights only past verified progress, within the pipeline and the window;
	// with flights out, only to send entries (heartbeats go when none is).
	const std::size_t depth = peer.verified ? flow_.pipeline : 1;
	if (peer.flights.size() >= depth || (!peer.flights.empty() && (peer.next > last_index() || peer.window >= flow_.window_bytes))) { return; }
	if (peer.next <= base_index_ || peer.requested) {
		if (!peer.flights.empty()) { return; }  // an install starts once nothing is in flight
		if (!peer.lacks_base && !peer.requested) {
			peer.next = base_index_ + 1;  // a timeout or the leader's own compaction, not the peer, put it here
		} else {
			SnapshotKey key{durable_.term, token(), {base_index_, base_term_}};
			peer.snapshot.emplace(SnapshotFlight{key, SnapshotPhase::AwaitSource, now_}); peer.snapshot_retry_clock.reset();
			output.emplace_back(SnapshotNeeded{id, key}); keepalive(id, peer, output); return;
		}
	}
	Index previous = peer.next - 1;
	std::vector<Entry> batch; std::size_t bytes = 0;
	// Node limits bound each entry; the group's limits in force, and the nodes', bound the
	// batch, which always takes a first entry that fits the nodes.
	const auto wire = peer_wire_limits(id); const auto& group = limits_in_force();
	const auto rpc_entries = std::min(wire.rpc_entries, group.rpc_entries);
	const auto rpc_bytes = std::min<std::uint64_t>({wire.rpc_bytes, group.rpc_bytes, flow_.frame_bytes ? flow_.frame_bytes : wire.rpc_bytes, peer.frame});
	for (Index index = peer.next; index <= last_index() && batch.size() < rpc_entries; ++index) {
		const auto& entry = log_entry(index);
		if (!fits(entry, wire) || entry.payload.size() > wire.rpc_bytes) { break; }
		if (!batch.empty() && (bytes >= rpc_bytes || entry.payload.size() > rpc_bytes - bytes)) { break; }  // a first entry may exceed the frame
		bytes += entry.payload.size(); batch.push_back(entry);
	}
	// An entry above this peer's limits goes by install: until then it hears heartbeats.
	peer.blocked = batch.empty() && peer.next <= last_index();
	if (peer.blocked) { peer.retry_after = deadline(timing_.heartbeat); ++held_back_; }
	auto rpc = token(); peer.lacks_base = false;  // this append may change what the peer holds
	peer.flights.push_back(Flight{rpc, previous, previous + batch.size(), probe, now_, false, recording(), bytes, durable_.commit_index});
	peer.window += bytes;
	peer.next = previous + batch.size() + 1;  // optimistic (Raft §10.2.1)
	output.emplace_back(Send{id, AppendRequest{hard_.term, rpc, previous, log_term(previous), durable_.commit_index, probe, std::move(batch), data_matched(), start_, grant(peer)}});
	// Fill the pipeline: further flights carry entries only, never the same probe again.
	if (!peer.blocked && peer.next <= last_index()) { replicate(id, peer, output, 0); }
}

inline Index Core::data_matched() const {
	Index least = maximum;
	for (const auto& x : membership().members) {
		if (x.role != MemberRole::Voter) { continue; }
		if (x.incarnation == configuration_.local) { least = std::min(least, last_index()); continue; }
		auto found = peers_.find(x.incarnation);
		least = std::min(least, found == peers_.end() ? Index{0} : found->second.matched);
	}
	return least == maximum ? 0 : least;
}

inline void Core::advance_commit(Actions& output) {
	if (busy() || role_ != Role::Leader) { return; }
	// Voters and witnesses of the membership in force count; the leader itself only while
	// it is one (D4), learners never.
	std::vector<Index> matches;
	if (is_voter(configuration_.local)) { matches.push_back(last_index()); }
	for (const auto& [id, peer] : peers_) {
		if (is_voter(id)) { matches.push_back(peer.matched); }
	}
	if (matches.size() < quorum()) { return; }
	std::sort(matches.begin(), matches.end(), std::greater<Index>());
	auto candidate = matches[quorum() - 1];
	if (candidate <= durable_.commit_index || log_term(candidate) != hard_.term) { return; }
	hard_.commit_index = candidate;
	persist(StorageBatch{hard_, std::nullopt}, {}, output);
}

}  // namespace kronuz::consensus

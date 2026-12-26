// Core's membership: the configurations in force, D3 changes and removals, and the limits each applies (R16)
#pragma once

#include "core.h"

namespace kronuz::consensus {

inline std::vector<NodeId> Core::peers() const {
	std::vector<NodeId> out;
	for (const auto& [id, peer] : peers_) { out.push_back(id); }
	return out;
}

inline std::optional<Membership> Core::snapshot_membership(NodeId peer) const {
	const bool founding = std::find(configuration_.voters.begin(), configuration_.voters.end(), peer) != configuration_.voters.end();
	return founding ? base_membership() : std::optional<Membership>(base_membership_);
}

inline const Membership& Core::membership_at(Index index) const {
	auto it = configs_.upper_bound(index);
	return it == configs_.begin() ? base_membership_ : std::prev(it)->second;
}

inline bool Core::can_change_membership() const noexcept {
	return started_ && role_ == Role::Leader && !busy() && !transfer_ && !witness_self() && durable_.commit_index > base_index_ &&
		log_term(durable_.commit_index) == hard_.term && (configs_.empty() || configs_.rbegin()->first <= durable_.commit_index);
}

inline std::optional<Membership> Core::removal() const {
	const auto& committed = committed_membership();
	if (!started_ || role_ != Role::Leader || busy() || !committed.leaving || committed != membership() || log_term(durable_.commit_index) != hard_.term) { return std::nullopt; }
	Membership next = committed;
	std::erase_if(next.members, [&](const Member& x) { return x.incarnation == committed.leaving; });
	next.leaving = 0;
	return next;
}

inline std::optional<Index> Core::progress(NodeId incarnation) const {
	if (role_ != Role::Leader) { return std::nullopt; }
	if (incarnation == configuration_.local) { return last_index(); }
	auto found = peers_.find(incarnation);
	return found == peers_.end() ? std::nullopt : std::optional<Index>(found->second.matched);
}

inline std::vector<NodeId> Core::voters() const {
	std::vector<NodeId> out;
	for (const auto& x : membership().members) { if (voting(x.role)) { out.push_back(x.incarnation); } }
	return out;
}

inline std::set<NodeId> Core::replicas() const {
	std::set<NodeId> out;
	for (const auto& x : membership().members) { out.insert(x.incarnation); }
	for (const auto& x : committed_membership().members) { out.insert(x.incarnation); }
	out.erase(configuration_.local);
	return out;
}

inline std::optional<Membership> Core::retain_base_membership(std::optional<Membership> m) const {
	if (!m || *m == fixed_membership(configuration_)) { return std::nullopt; }
	return m;
}

inline void Core::note_append(const Entry& entry) {
	if (entry.kind != EntryKind::Configuration) { return; }
	auto m = decode_membership(entry.payload);
	if (!m.limits) { m.limits = membership_at(entry.index - 1).limits; }
	configs_[entry.index] = std::move(m);
	++membership_version_;
}

inline Limits Core::wire_limits() const {
	// Cached until the membership, the committed membership, or a report changes: a
	// leader asks once per RPC, and the scan is over every member.
	auto committed_at = configs_.upper_bound(durable_.commit_index);
	const std::pair<std::uint64_t, Index> key{membership_version_, committed_at == configs_.begin() ? 0 : std::prev(committed_at)->first};
	Limits out = limits_in_force();
	if (wire_.key == key) {
		out.command_bytes = wire_.command_bytes; out.rpc_bytes = wire_.rpc_bytes; out.rpc_entries = wire_.rpc_entries;
		return out;
	}
	auto cap = [&](const Limits& node) {
		out.command_bytes = std::min(out.command_bytes, node.command_bytes);
		out.rpc_bytes = std::min(out.rpc_bytes, node.rpc_bytes);
		out.rpc_entries = std::min(out.rpc_entries, node.rpc_entries);
	};
	cap(limits_);
	for (NodeId member : replicas()) {
		if (auto found = peer_limits_.find(member); found != peer_limits_.end()) { cap(found->second); }
	}
	wire_ = WireCap{key, out.command_bytes, out.rpc_bytes, out.rpc_entries};
	return out;
}

inline Limits Core::peer_wire_limits(NodeId peer) const {
	Limits out = limits_;
	auto cap = [&](const Limits& node) {
		out.command_bytes = std::min(out.command_bytes, node.command_bytes);
		out.rpc_bytes = std::min(out.rpc_bytes, node.rpc_bytes);
		out.rpc_entries = std::min(out.rpc_entries, node.rpc_entries);
	};
	cap(limits_);
	if (auto found = peer_limits_.find(peer); found != peer_limits_.end()) { cap(found->second); }
	return out;
}

inline void Core::handle(PeerLimits report, Actions&) {
	if (!report.incarnation || report.incarnation == configuration_.local) { return; }
	try { validate_limits(report.limits); } catch (const std::invalid_argument&) { return; }
	peer_limits_[report.incarnation] = report.limits; ++membership_version_;
}

inline bool Core::fits(const Entry& entry, const Limits& limits) {
	return retained_detail::payload_fits(entry.kind, entry.payload.size(), limits.command_bytes);
}

inline const Limits& Core::recovered_limits(Index index) const {
	const auto& m = membership_at(index - 1);
	return m.limits ? *m.limits : ceilings;
}

inline void Core::note_base(Index through) {
	++membership_version_;
	base_membership_ = membership_at(through);
	configs_.erase(configs_.begin(), configs_.upper_bound(through));
}

inline void Core::handle(ChangeMembership change, Actions& output) {
	auto reject = [&](RejectReason reason) { output.emplace_back(Reject{change.request, reason}); };
	if (busy()) { reject(RejectReason::Busy); return; }
	if (!started_ || role_ != Role::Leader || witness_self()) { reject(RejectReason::NotLeader); return; }
	if (transfer_) { reject(RejectReason::Busy); return; }
	const auto& current = membership();
	// D3: (a) the leader committed an entry of its term; (b) no configuration above the
	// commit index; (c) a promoted learner has matched the commit index.
	// A lazy leader appends its deferred NoOp, and the change passes once it commits.
	if (durable_.commit_index == 0 || log_term(durable_.commit_index) != hard_.term ||
		(!configs_.empty() && configs_.rbegin()->first > durable_.commit_index)) {
		if (noop_deferred_ && !append_noop({}, output)) { reject(RejectReason::LogFull); return; }
		reject(RejectReason::NotReady); return;
	}
	try {
		validate_change(current, change.next, limits_in_force());
	} catch (const std::invalid_argument&) {
		reject(RejectReason::InvalidMembership); return;
	}
	// Nor one the peers cannot read: the write-version knob bounds its RFTM version.
	if (membership_version_of(change.next) > configuration_version()) { reject(RejectReason::InvalidMembership); return; }
	// A witness incarnation holds no application state (its ranges were acknowledged, never
	// applied): it leaves only by removal, and a data member joins under a new incarnation.
	for (const auto& x : change.next.members) {
		auto old = find_member(current, x.incarnation);
		if (old && old->role == MemberRole::Witness && x.role != MemberRole::Witness) { reject(RejectReason::InvalidMembership); return; }
	}
	// A group's limits stay within the node's, which bound its transport, admission,
	// codec, and Worker; a group lowers and raises them beneath (R16).
	if (change.next.limits && !within(*change.next.limits, limits_)) { reject(RejectReason::InvalidMembership); return; }
	// Nor above any reported member's node, the new membership's included.
	if (change.next.limits) {
		for (const auto& x : change.next.members) {
			auto found = peer_limits_.find(x.incarnation);
			if (found == peer_limits_.end()) { continue; }
			const auto& node = found->second;
			const auto& l = *change.next.limits;
			if (l.command_bytes > node.command_bytes || l.rpc_bytes > node.rpc_bytes || l.rpc_entries > node.rpc_entries) { reject(RejectReason::InvalidMembership); return; }
		}
	}
	for (const auto& x : change.next.members) {
		auto old = find_member(current, x.incarnation);
		if (old && !voting(old->role) && voting(x.role)) {
			auto progress = this->progress(x.incarnation);
			if (!progress || *progress < durable_.commit_index) { reject(RejectReason::NotReady); return; }
		}
	}
	propose_membership(change.request, change.next, output);
}

inline bool Core::configuration_fits(std::size_t bytes) const {
	const auto byte_cap = retained_.log_bytes;
	return last_index() < maximum - 1 && entries_.charged_entries() < std::min(limits_in_force().log_entries, retained_.log_entries) &&
		entries_.charged_bytes() <= byte_cap && bytes <= byte_cap - entries_.charged_bytes();
}

inline void Core::propose_membership(RequestId request, const Membership& next, Actions& output) {
	Entry entry{last_index() + 1, hard_.term, EntryKind::Configuration, encode_membership(next, configuration_version())};
	if (!configuration_fits(entry.payload.size())) {
		if (request) { output.emplace_back(Reject{request, RejectReason::LogFull}); }
		return;
	}
	log_bytes_ += entry.payload.size(); entries_.push_back(entry); note_append(entry);
	for (NodeId replica : replicas()) {
		if (!peers_.contains(replica)) { peers_.emplace(replica, Peer{last_index(), 0, {}}); }
	}
	Actions deferred;
	if (request) { deferred.emplace_back(ProposalPlaced{request, hard_.term, entry.index}); }
	persist(StorageBatch{std::nullopt, LogMutation{entry.index, {std::move(entry)}}}, std::move(deferred), output);
}

}  // namespace kronuz::consensus

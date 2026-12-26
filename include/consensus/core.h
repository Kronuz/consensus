/*
 * Copyright (c) 2026 Germán Méndez Bravo (Kronuz)
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in
 * all copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
 * THE SOFTWARE.
 */

#pragma once

#include "types.h"
#include "retained_state.h"
#include "retained_log.h"
#include "retirement.h"
#include <algorithm>
#include <limits>
#include <map>
#include <memory>
#include <set>
#include <stdexcept>
#include <type_traits>
#include <utility>

namespace kronuz::consensus {

// A replica's consensus position at close (docs/mechanisms/quiescence.md): its hard state,
// the end of its log, the membership in force and the index it is in force from, and the
// leader it knew in its term. A matching one reopens the group with no election.
struct ClosedState {
	HardState hard;
	LogBoundary last{0, 0};
	Membership membership;
	Index membership_index = 0;
	NodeId leader = 0;
	bool operator==(const ClosedState&) const = default;
};
// What binds a closed state to one replica of one group: a replaced replica (a new group
// incarnation in the journal's table, a new member incarnation) never takes another's.
struct ClosedIdentity {
	Identity cluster{}, configuration{};
	std::uint64_t group = 0, incarnation = 0;
	NodeId local = 0;
	bool operator==(const ClosedIdentity&) const = default;
};

namespace closed_detail {
inline constexpr std::string_view magic{"RFTCLOS1", 8};
// RFTCLOS's family and versions read apart: another version is kronuz::journal::Unsupported.
inline constexpr kronuz::journal::Format format{"RFTCLOS", 1, 1, 1};
inline constexpr std::size_t fixed_bytes = 132;  // every field but the membership's bytes
// The record's rules; names the first one broken, null when none is.
inline const char* invalid(const ClosedState& s, NodeId local) {
	const auto& h = s.hard;
	if ((h.term == 0 && h.voted_for) || (h.voted_for && *h.voted_for == 0)) { return "closed state ballot"; }
	if (h.commit_index > s.last.index || s.last.term > h.term || (s.last.index == 0) != (s.last.term == 0)) { return "closed state log"; }
	if (s.membership_index > s.last.index) { return "closed state membership index"; }
	if (s.leader && s.leader == local && h.voted_for != local) { return "closed state leader without its ballot"; }
	return nullptr;
}
} // namespace closed_detail

// RFTCLOS1: the closed state's bytes, CRC32C at the end. Throws std::invalid_argument for a
// state the record's rules refuse.
inline std::string encode_closed_state(const ClosedState& state, const ClosedIdentity& id) {
	using kronuz::journal::put32;
	using kronuz::journal::put64;
	if (auto why = closed_detail::invalid(state, id.local)) { throw std::invalid_argument(why); }
	validate_membership(state.membership, ceilings);
	auto membership = encode_membership(state.membership);
	std::string bytes(closed_detail::magic);
	put32(bytes, static_cast<std::uint32_t>(closed_detail::fixed_bytes + membership.size()));
	bytes.append(id.cluster.data(), id.cluster.size()); bytes.append(id.configuration.data(), id.configuration.size());
	for (auto v : {id.group, id.incarnation, id.local, state.hard.term, state.hard.voted_for.value_or(0), state.hard.commit_index,
			 state.last.index, state.last.term, state.leader, state.membership_index}) { put64(bytes, v); }
	put32(bytes, static_cast<std::uint32_t>(membership.size())); bytes += membership;
	put32(bytes, kronuz::journal::crc32c(bytes));
	return bytes;
}
// Throws kronuz::journal::Corruption for damaged bytes, another replica's record, or a state
// the record's rules refuse, and kronuz::journal::Unsupported for another RFTCLOS version.
inline ClosedState decode_closed_state(std::string_view bytes, const ClosedIdentity& expected) {
	using kronuz::journal::Corruption;
	using kronuz::journal::get32;
	using kronuz::journal::get64;
	kronuz::journal::judge(closed_detail::format, bytes);
	if (bytes.size() < closed_detail::fixed_bytes || bytes.substr(0, 8) != closed_detail::magic) { throw Corruption("closed state magic"); }
	auto body = bytes.substr(0, bytes.size() - 4), tail = bytes.substr(bytes.size() - 4);
	if (get32(tail) != kronuz::journal::crc32c(body)) { throw Corruption("closed state checksum"); }
	body.remove_prefix(8);
	if (get32(body) != bytes.size()) { throw Corruption("closed state length"); }
	ClosedIdentity id;
	std::copy_n(body.begin(), 16, id.cluster.begin()); std::copy_n(body.begin() + 16, 16, id.configuration.begin()); body.remove_prefix(32);
	id.group = get64(body); id.incarnation = get64(body); id.local = get64(body);
	if (id != expected) { throw Corruption("closed state of another replica"); }
	ClosedState s;
	s.hard.term = get64(body);
	if (auto vote = get64(body)) { s.hard.voted_for = vote; }
	s.hard.commit_index = get64(body);
	s.last.index = get64(body); s.last.term = get64(body);
	s.leader = get64(body); s.membership_index = get64(body);
	if (get32(body) != body.size()) { throw Corruption("closed state membership length"); }
	s.membership = decode_membership(body);
	if (auto why = closed_detail::invalid(s, id.local)) { throw Corruption(why); }
	return s;
}

// One owning executor. No I/O, clock reads, entropy, or application callbacks.
// Persist changes are staged internally; all dependent actions are deferred.
class Core {
	struct CaptureOwner { const Core* core; };
public:
	Core(FixedConfiguration configuration, RecoveredState recovered, Limits limits = {}, Timing timing = {}, Flow flow = {}, RetainedStatePolicy retained = {})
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
	~Core() { capture_owner_->core = nullptr; }
	Core(const Core&) = delete;
	Core& operator=(const Core&) = delete;
	Role role() const noexcept { return role_; }
	Term term() const noexcept { return hard_.term; }
	// The host's write-version knob (docs/mechanisms/hello.md): the newest RFTM version its peers
	// all read, current by default. Set between steps; throws std::invalid_argument for a version
	// this build does not write.
	void write_version(std::uint32_t version) { check_write_version(version); write_version_ = version; }
	std::uint32_t write_version() const noexcept { return write_version_; }
	// The version a Configuration entry is written at: the knob, raised to the committed
	// configuration's own, which every member holding it already reads.
	std::uint32_t configuration_version() const noexcept { return std::max(write_version_, membership_version_of(committed_membership())); }
	Index committed() const noexcept { return durable_.commit_index; }
	Index applied() const noexcept { return applied_; }
	// The application epoch: Repair advances it, and a LocalCheckpoint from an older one is
	// rejected, so a capture of damaged state never becomes the base.
	std::uint64_t epoch() const noexcept { return epoch_; }
	std::size_t retained_log_bytes() const noexcept { return log_bytes_; }
	// Appends sent empty because the peer's next entry is above its limits (M8).
	std::uint64_t held_back() const noexcept { return held_back_; }
	std::size_t retired_log_bytes() const noexcept { return entries_.retired_bytes(); }
	std::size_t retired_log_entries() const noexcept { return entries_.retired_entries(); }
	void retire_log() noexcept { entries_.retire(256, limits_.command_bytes); }
	// Terminal host operation: accepted storage and external capture consumers
	// must settle first. This abandons protocol interest, never acknowledges IO.
	void begin_retirement() noexcept {
		if (retiring_) { return; }
		retiring_ = true; capture_owner_->core = nullptr;
		entries_.clear(); log_bytes_ = 0; staged_.clear(); staged_bytes_ = 0;
	}
	bool retirement_step(detail::RetirementBudget& budget) noexcept {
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
	bool retirement_drained() const noexcept {
		return retiring_ && !pending_ && !install_ && !captured_ && reads_.empty() && forwarded_.empty() &&
			peers_.empty() && grants_.empty() && !entries_.charged_entries();
	}
	Index last_index() const noexcept { return base_index_ + static_cast<Index>(entries_.size()); }
	Index base_index() const noexcept { return base_index_; }
	LogBoundary base_boundary() const noexcept { return {base_index_, base_term_}; }
	std::optional<SnapshotKey> awaiting_snapshot(NodeId peer) const {
		auto found = peers_.find(peer);
		if (retiring_ || role_ != Role::Leader || found == peers_.end() || !found->second.snapshot || found->second.snapshot->phase != SnapshotPhase::AwaitSource) { return std::nullopt; }
		return found->second.snapshot->key;
	}
	bool snapshot_active(NodeId peer, const SnapshotKey& key) const {
		auto found = peers_.find(peer);
		return !retiring_ && role_ == Role::Leader && hard_.term == durable_.term && found != peers_.end() && found->second.snapshot && found->second.snapshot->key == key;
	}
	bool snapshot_sending(NodeId peer, const SnapshotKey& key) const {
		auto found = peers_.find(peer);
		return snapshot_active(peer, key) && found->second.snapshot->phase == SnapshotPhase::Sending;
	}
	bool busy() const noexcept { return pending_.has_value() || install_; }
	// A lazy leader's NoOp, not yet in the log: placed ahead of its first write
	// (docs/mechanisms/lazy-noop.md).
	bool noop_deferred() const noexcept { return noop_deferred_; }
	// Pipelined proposals (docs/DRIVER.md): those accepted and not yet placed, staged or in the
	// batch persisting, at most Flow::pipeline; the staged ones and their command bytes.
	std::size_t proposals_in_flight() const noexcept { return staged_.size() + (pending_ ? pending_->proposals : 0); }
	std::size_t staged() const noexcept { return staged_.size(); }
	std::size_t staged_bytes() const noexcept { return staged_bytes_; }
	// Whether a proposal of `bytes` fits the staged batch: fewer than Flow::pipeline in flight,
	// within one storage batch, Flow::window_bytes and one append frame (Flow::frame_bytes, else
	// the pacing floor) unless it is the only one staged, so each batch reaches a peer in one append.
	// While a persistence is out, only a proposal the batch would place, and only above depth 1:
	// depth 1 persists each proposal alone once Core is idle; any other waits.
	bool takes(std::size_t bytes) const noexcept {
		if (install_ || proposals_in_flight() >= flow_.pipeline || staged_.size() + noop_deferred_ >= retained_.batch_entries) { return false; }
		if (busy() && (flow_.pipeline == 1 || proposal_refusal(bytes, staged_.size(), staged_bytes_))) { return false; }
		if (staged_.empty()) { return true; }
		const auto cap = std::min<std::uint64_t>({flow_.window_bytes, retained_.batch_bytes, flow_.frame_bytes ? flow_.frame_bytes : frame_floor});
		return staged_bytes_ <= cap && bytes <= cap - staged_bytes_;
	}
	bool transferring() const noexcept { return transfer_ != nullptr; }
	// The incarnations a leader replicates to (every member, and removed ones until their
	// removal commits); empty otherwise.
	std::vector<NodeId> peers() const {
		std::vector<NodeId> out;
		for (const auto& [id, peer] : peers_) { out.push_back(id); }
		return out;
	}
	// The limits the group applies to its next entry (R16).
	const Limits& group_limits() const { return limits_in_force(); }
	// The membership in force at the base index, as a snapshot carries it; absent for a
	// fixed group's founding membership.
	std::optional<Membership> base_membership() const { return retain_base_membership(base_membership_); }
	// The base membership a snapshot for `peer` carries: implicit only for a founding voter,
	// which knows the founding membership; explicit for anyone else, a joiner included (D5).
	std::optional<Membership> snapshot_membership(NodeId peer) const {
		const bool founding = std::find(configuration_.voters.begin(), configuration_.voters.end(), peer) != configuration_.voters.end();
		return founding ? base_membership() : std::optional<Membership>(base_membership_);
	}
	std::optional<RetainedUsage> retained_suffix(LogBoundary boundary) const {
		if (!boundary.index || !boundary.term || boundary.index < base_index_ || boundary.index >= maximum) { return std::nullopt; }
		if (!retains_suffix(boundary)) { return RetainedUsage{}; }
		return RetainedUsage{static_cast<std::size_t>(last_index() - boundary.index),
			entries_.suffix_bytes(static_cast<std::size_t>(boundary.index - base_index_))};
	}
	std::optional<RetainedUsage> capture_usage(const LocalCheckpoint& request) const {
		if (checkpoint_rejection(request)) { return std::nullopt; }
		return retained_suffix({request.through, request.term});
	}
	std::optional<RetainedUsage> capture_usage(const InstallPrepared& request) const {
		if (install_rejection(request)) { return std::nullopt; }
		return retained_suffix(request.boundary);
	}
	Index witness_bound() const noexcept { return witness_bound_; }
	const HardState& durable_hard_state() const noexcept { return durable_; }
	const FixedConfiguration& configuration() const noexcept { return configuration_; }
	// The membership in force (the newest Configuration entry in the log, committed or not)
	// and the committed one: the newest at or below the durable commit index (Track C, D1).
	const Membership& membership() const noexcept { return configs_.empty() ? base_membership_ : configs_.rbegin()->second; }
	const Membership& committed_membership() const noexcept { return membership_at(durable_.commit_index); }
	// The membership in force at `index`: the newest Configuration entry at or below it.
	const Membership& membership_at(Index index) const {
		auto it = configs_.upper_bound(index);
		return it == configs_.begin() ? base_membership_ : std::prev(it)->second;
	}
	// Whether a ChangeMembership would pass D3's preconditions now: a leader, not busy or
	// transferring and not a witness, that committed an entry of its term, with no
	// configuration above its commit index.
	bool can_change_membership() const noexcept {
		return started_ && role_ == Role::Leader && !busy() && !transfer_ && !witness_self() && durable_.commit_index > base_index_ &&
			log_term(durable_.commit_index) == hard_.term && (configs_.empty() || configs_.rbegin()->first <= durable_.commit_index);
	}
	// D3: the removal of a committed replacement's leaving member, which the leader's next
	// admitted Tick proposes; the Worker plans that Tick as this change (one configuration append).
	std::optional<Membership> removal() const {
		const auto& committed = committed_membership();
		if (!started_ || role_ != Role::Leader || busy() || !committed.leaving || committed != membership() || log_term(durable_.commit_index) != hard_.term) { return std::nullopt; }
		Membership next = committed;
		std::erase_if(next.members, [&](const Member& x) { return x.incarnation == committed.leaving; });
		next.leaving = 0;
		return next;
	}
	// A member's matched index, as the leader knows it (D8).
	std::optional<Index> progress(NodeId incarnation) const {
		if (role_ != Role::Leader) { return std::nullopt; }
		if (incarnation == configuration_.local) { return last_index(); }
		auto found = peers_.find(incarnation);
		return found == peers_.end() ? std::nullopt : std::optional<Index>(found->second.matched);
	}

	// The leader this node knows of in its term; 0 for none.
	NodeId leader() const noexcept { return leader_; }
	// Read leases (docs/mechanisms/read-lease.md): the Core time (as Tick::now) until which this
	// member may answer from its state at `applied`; 0 for none, and always with lease_drift 0.
	std::uint64_t lease_until(Index applied) const {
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
	// Read leases: the part of a frame the lease reads, stepped when the host cannot hand the frame
	// over yet (the Worker waits: a persistence outstanding, its own storage): at a follower its
	// leader's append (contact, grant, an answer for what its durable log holds), at a leader an
	// answer (CheckQuorum, echo, anchor). A frame whose full step needs no storage (a pre-vote, a
	// read's index or its answer, in a term at or below this node's) is stepped whole. `done`:
	// nothing of the frame is left for its step (docs/mechanisms/read-lease.md, "The lease step").
	// The frame is not moved; stepping it again changes nothing.
	struct LeaseStep { Actions actions; bool done = false; };
	LeaseStep lease_step(const Receive& receive) {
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
	// Read leases: a Tick that drives nothing, a busy Core's Tick and the one the Worker steps while it
	// owes the Core's next persistence to a checkpoint's capture: the clock, a leased leader's
	// keepalives once its heartbeat is due (lease_heartbeat), and forwarded reads' deadlines.
	Actions lease_tick(Tick tick) {
		Actions output;
		if (retiring_ || role_ == Role::Fenced) { return output; }
		try { lease_tick(tick, output); }
		catch (const std::exception& error) { fence(error.what(), output); }
		return output;
	}
	// The closed state, when this replica can close now: started, not fenced or retiring,
	// nothing persisting or out for application, applied at the commit index and a checkpoint
	// there (docs/mechanisms/quiescence.md). Rest is not required: closing an awake group is
	// safe, and its reopen may cost an election.
	std::optional<ClosedState> closed_state() const {
		if (!started_ || retiring_ || role_ == Role::Fenced || busy() || !staged_.empty() || delivered_through_ || reinstall_ || applied_ != durable_.commit_index ||
			base_index_ != applied_ || membership().members.empty()) { return std::nullopt; }
		return ClosedState{durable_, {last_index(), log_term(last_index())}, membership(), membership_index(), leader_};
	}
	// Before Start: resumes the closed term when `closed` matches the recovered state exactly
	// (hard state, last index and term, membership and its index); false, changing nothing,
	// for a stale one. The first storage batch then carries the hard state (the term record).
	bool reopen(const ClosedState& closed) {
		if (started_) { throw std::logic_error("reopen after start"); }
		if (auto why = closed_detail::invalid(closed, configuration_.local)) { throw std::invalid_argument(why); }
		if (closed.hard != durable_ || closed.last != LogBoundary{last_index(), log_term(last_index())} ||
			closed.membership != membership() || closed.membership_index != membership_index()) { return false; }
		// A leader with no entry of its term resumes lazy only under condition (1).
		if (closed.leader == configuration_.local && closed.last.term != closed.hard.term && !defers_noop(closed.hard.commit_index, closed.last.index)) { return false; }
		resume_ = closed.leader; term_record_ = true;
		return true;
	}
	// The log holds `boundary`: it is the base, or an entry the log retains with that term.
	bool retains_suffix(LogBoundary boundary) const {
		return boundary.index >= base_index_ && boundary.index <= last_index() && log_term(boundary.index) == boundary.term;
	}
	// The term of the entry at `index`, while the retained log or its base holds it.
	std::optional<Term> term_at(Index index) const {
		if (index < base_index_ || index > last_index() || (index == 0 && base_index_ == 0)) { return std::nullopt; }
		return log_term(index);
	}
	// The earliest Tick time (as Tick::now) at which a Tick changes Core's state beyond its clock
	// (docs/mechanisms/deadlines.md); `maximum` when none would: before Start, while a persistence
	// is outstanding (its Persisted is the next event; a leased leader's heartbeat and a forwarded
	// read's deadline still fall due), fenced, retiring, at rest, or a member that never campaigns. A host that
	// ticks by then delays nothing; an earlier Tick is harmless.
	// Retirement, a D3 removal and a witness's hand-off are due at once; a follower's deadlines and
	// a leader's heartbeat may be past; a leader's others count only while ahead of the clock.
	std::uint64_t next_deadline() const {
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

	class FrozenCheckpoint {
	public:
		const RecoveredState& metadata() const { validate(); return state_; }
		std::size_t size() const { validate(); return count_; }
		const Entry& entry(std::size_t offset) const {
			validate(); if (offset >= count_) { throw std::out_of_range("frozen checkpoint offset"); }
			return owner_->core->log_entry(state_.base_index + offset + 1);
		}
		Token token() const noexcept { return token_; }
	private:
		friend class Core;
		FrozenCheckpoint(const Core& owner, Token token, RecoveredState state, std::size_t count)
			: owner_(owner.capture_owner_), token_(token), state_(std::move(state)), count_(count) {}
		void validate() const {
			auto* core = owner_ ? owner_->core : nullptr;
			if (!core || core->role_ == Role::Fenced ||
				!((core->pending_ && core->pending_->token == token_ && core->pending_->checkpoint) ||
				(core->install_ && core->install_->token == token_ && !core->install_->published))) {
				throw std::logic_error("stale frozen checkpoint capability");
			}
		}
		std::shared_ptr<CaptureOwner> owner_;
		Token token_;
		RecoveredState state_;
		std::size_t count_;
	};
	struct CapturedActions { Actions actions; std::optional<FrozenCheckpoint> capture; };
	// Trusted Worker path: the same transition retains a validated range rather
	// than materializing its entries into the legacy persistence action.
	CapturedActions step_capture(Event event) {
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

	Actions step(Event event) {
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
	// Quiescence (docs/mechanisms/quiescence.md): at rest, with no timer armed.
	bool resting() const noexcept { return resting_; }
	// The node (Member::node) of the leader this node knows of; 0 for none.
	NodeId leader_node() const {
		if (!leader_) { return 0; }
		auto member = find_member(membership(), leader_);
		return member ? member->node : leader_;
	}

private:
	// `log_from`: the first index its log mutation replaces, 0 for none.
	struct Pending { Token token; HardState hard; Actions deferred; bool elected = false; std::optional<std::pair<Index, Term>> checkpoint; std::size_t proposals = 0; Index log_from = 0; };
	struct PendingInstall {
		Token token, prepared; RequestId request; LogBoundary boundary; HardState hard;
		Actions deferred; bool retain_suffix, published = false;
		std::optional<Membership> membership{};
		RequestId reinstall = 0;  // the install request it serves, which completes at activation
	};
	// `recorded`: sent while a read lease may anchor at it (docs/mechanisms/read-lease.md).
	struct Flight { Token rpc; Index previous, through; Token read_probe; std::uint64_t sent; bool keepalive = false, recorded = false; std::uint64_t bytes = 0; Index commit = 0; };
	enum class SnapshotPhase { AwaitSource, Sending };
	// `active`: when the flight began its phase or last progressed (docs/mechanisms/snapshot-progress.md).
	struct SnapshotFlight { SnapshotKey key; SnapshotPhase phase; std::uint64_t active; };
	// Up to `pipeline` Append RPCs and `window_bytes` in flight (D15), oldest first, `next`
	// past the last; one flight at verified progress until a first success, and after a
	// failure or timeout. A snapshot's keepalive flies outside the window. `lacks_base`: the
	// peer's last refusal, unanswered by any append or image since, put `next` at or below the
	// base; only then does an install start, and a `next` there for any other reason probes the base.
	struct Peer {
		// A few flights (Flow::pipeline): a vector, not a deque's 4 KiB block per idle peer.
		Index next = 1, matched = 0; std::vector<Flight> flights; std::uint64_t retry_after = 0; std::optional<SnapshotFlight> snapshot{}; std::optional<std::uint64_t> snapshot_retry_clock{}; bool blocked = false;
		std::optional<Flight> keepalive{}; bool verified = false, lacks_base = false; std::uint64_t window = 0;
		Index told = 0;  // the commit index an acknowledged append carried
		Token woke = 0;  // the last token issued when an unprompted acknowledgement arrived
		// The payload bytes one append carries, paced to the path (docs/mechanisms/append-pacing.md).
		std::uint64_t frame = frame_floor;
		// Back to one flight, resuming at `from` (the oldest flight's start: nothing before it is in doubt).
		void reset_flights(Index from) { flights.clear(); window = 0; verified = false; next = std::max(matched + 1, from); }
		// Install requests (docs/mechanisms/install-request.md): `requested` while the image one
		// started is owed; `imaged`, the base of the last image the peer installed or rejected.
		bool requested = false; Index imaged = 0;
		// Read leases: the send time and commit index of the newest recorded append the peer
		// answered, and the newest of this start's appends it answered, which grants echo.
		std::optional<std::pair<std::uint64_t, Index>> anchor{}; Token echo = 0;
	};
	// A leader's read; `from` a follower's forwarded one, answered by ReadIndexResponse{start, token}.
	struct PendingRead { RequestId request; Token probe; Term term; Index index; std::set<NodeId> acknowledgements; NodeId from = 0; Token start = 0, token = 0; };
	// A follower's read forwarded to `leader` in `term` at `sent`; `index` the leader's answer,
	// 0 until it arrives (docs/mechanisms/follower-read.md).
	struct ForwardedRead { RequestId request; Token token; Term term; NodeId leader; std::uint64_t sent; Index index = 0; };
	// `left`: a TimeoutNow went out; with read leases its abort steps the leader down.
	struct Transfer { NodeId target; Token token; std::uint64_t until; bool sent = false, left = false; };
	// A follower's read lease (docs/mechanisms/read-lease.md), for its leader in its term: the ring
	// of its last answers to it (the leader's start and rpc, and when it answered), the newest rpc
	// it answered of each start, and the entries grants added, sorted by index with `until`
	// rising, so none dominates another.
	struct LeaseAnswer { Token start = 0, rpc = 0; std::uint64_t at = 0; };
	struct LeaseEntry { Index index; std::uint64_t until; };
	static constexpr std::size_t lease_ring = 16;
	struct FollowerLease {
		Term term = 0; NodeId leader = 0;
		std::array<LeaseAnswer, lease_ring> ring{}; std::size_t next = 0;
		std::vector<std::pair<Token, Token>> newest;
		std::vector<LeaseEntry> entries;
	};
	// The leader's lease: until when, over state from `index`, anchored at its clock's `anchor` (s_q).
	struct LeaderLease { std::uint64_t until; Index index; std::uint64_t anchor; };
	static constexpr std::uint64_t million = 1'000'000;
	static constexpr std::uint64_t lease_rounding = 2;  // d: the host's clock truncation and its check's rounding
	// wire_limits' caps, valid for its key: the membership version (from 1) and the committed
	// membership's index; a zero key holds none.
	struct WireCap { std::pair<std::uint64_t, Index> key{}; std::size_t command_bytes = 0, rpc_bytes = 0, rpc_entries = 0; };
	static constexpr auto maximum = std::numeric_limits<std::uint64_t>::max();
	// Where an append's pacing starts, and the least it cuts to (one entry always goes).
	static constexpr std::uint64_t frame_floor = 64 << 10;
	// How long an append may take to be answered: within half the shorter of the RPC timeout and
	// the election timeout, the follower hears its leader before it campaigns.
	std::uint64_t frame_target() const { return std::min({timing_.rpc_timeout, timing_.election_min, std::uint64_t{1} << 32}) / 2; }
	// An answered append paces the next: one slower than the target scales the frame down to it,
	// one within half the target that filled at least half the frame doubles it, to rpc_bytes.
	void pace(Peer& peer, const Flight& flight) const {
		if (!flight.bytes) { return; }
		const auto took = now_ - flight.sent, target = frame_target();
		if (took > target) { peer.frame = std::max(frame_floor, flight.bytes * target / took); }
		else if (2 * took <= target && 2 * flight.bytes >= peer.frame) { peer.frame = std::min<std::uint64_t>(2 * peer.frame, limits_.rpc_bytes); }
	}
	bool is_voter(NodeId incarnation) const { return votes_in(membership(), incarnation); }
	std::vector<NodeId> voters() const {
		std::vector<NodeId> out;
		for (const auto& x : membership().members) { if (voting(x.role)) { out.push_back(x.incarnation); } }
		return out;
	}
	std::size_t quorum() const { return voter_count(membership()) / 2 + 1; }
	// The incarnations a leader replicates to: every member in force, and those of the
	// committed membership until their removal commits (D4).
	std::set<NodeId> replicas() const {
		std::set<NodeId> out;
		for (const auto& x : membership().members) { out.insert(x.incarnation); }
		for (const auto& x : committed_membership().members) { out.insert(x.incarnation); }
		out.erase(configuration_.local);
		return out;
	}
	// What a checkpoint or install records as its base membership: nothing for a fixed
	// configuration's founding membership, so a fixed group's bytes stay as they were.
	std::optional<Membership> retain_base_membership(std::optional<Membership> m) const {
		if (!m || *m == fixed_membership(configuration_)) { return std::nullopt; }
		return m;
	}
	// A Configuration entry without limits keeps those before it (R16).
	void note_append(const Entry& entry) {
		if (entry.kind != EntryKind::Configuration) { return; }
		auto m = decode_membership(entry.payload);
		if (!m.limits) { m.limits = membership_at(entry.index - 1).limits; }
		configs_[entry.index] = std::move(m);
		++membership_version_;
	}
	// The limits a group applies: its newest configuration's, else the node's (R16).
	const Limits& limits_of(const Membership& m) const { return m.limits ? *m.limits : limits_; }
	const Limits& limits_in_force() const { return limits_of(membership()); }
	// What a leader admits: the group's command and RPC limits, within its own node's and
	// every reported member's, so no member's transport or admission refuses a new command.
	Limits wire_limits() const {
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
	// What one peer's transport takes: its own node's limits and this node's, which encode
	// and admit the frame; no other member's, so a member reporting lower limits holds back
	// no other (M8). An entry above them, by command or RPC bytes, is held back; the peer
	// catches up by install once a checkpoint covers it (condition 22). The group's limits
	// are not among them: they apply by position, so an entry written before a lowering
	// stays sendable.
	Limits peer_wire_limits(NodeId peer) const {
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
	// A report that fails validation is ignored: a zero limit would empty every RPC.
	// Quiescence: what ends a rest. A leader's: a frame, a request, a report, or Wake; a
	// follower's: Wake (its leader's frames decide its rest; LeaderGone or its leader's Gone ends it).
	bool wakes(const Event& event) const {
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
	// Ends a rest: a leader heartbeats at once, rests again only once every replica acknowledges
	// that round, and starts CheckQuorum's window afresh; a follower's election timer runs from
	// now, and its re-acknowledgement is due at once (reacknowledge).
	void wake(Actions&) {
		resting_ = false;
		if (role_ == Role::Leader) {
			for (auto& [id, at] : answered_) { at = now_; }
			for (auto& [id, peer] : peers_) { peer.told = 0; }
			heartbeat_deadline_ = now_;
		} else {
			leader_contact_ = now_; reset_election(); acknowledge_at_ = now_;
		}
	}
	// A follower that leaves rest and keeps its leader, woken or on a frame that tells it nothing
	// new (a stale one), re-acknowledges its durable log to it every heartbeat interval, once
	// nothing persists, until a frame from it rests it again: a leader that still leads wakes or
	// stays awake on it and heartbeats it back to rest. `stale`: such a frame ended the rest.
	void reacknowledge(bool stale, std::pair<Term, NodeId> followed, Actions& output) {
		if (role_ != Role::Follower || resting_ || !leader_ || std::pair{hard_.term, leader_} != followed) { acknowledge_at_ = maximum; return; }
		if (stale && acknowledge_at_ == maximum) { acknowledge_at_ = deadline(timing_.heartbeat); }  // its answer went with it
		if (now_ < acknowledge_at_ || busy()) { return; }
		acknowledge_at_ = deadline(timing_.heartbeat);
		output.emplace_back(Send{leader_, AppendResponse{hard_.term, token(), true, last_index(), last_index() + 1, 0}});
	}
	// A leader at rest has nothing to send: every replica acknowledged its whole log and its
	// commit index, its term's entry is committed (a lazy leader holds none, lazy-noop.md), the
	// membership in force is committed and settled, and no read, transfer or snapshot is in progress.
	bool leader_at_rest() const {
		if (!timing_.quiesce || !started_ || role_ != Role::Leader || busy() || !staged_.empty() || !reads_.empty() || transfer_ || peers_.empty() || witness_self()) { return false; }
		if (durable_.commit_index != last_index() || (log_term(last_index()) != hard_.term && !noop_deferred_)) { return false; }
		const auto& committed = committed_membership();
		if (committed != membership() || committed.leaving || !votes_in(committed, configuration_.local) || peers_.size() != replicas().size()) { return false; }
		for (const auto& [id, peer] : peers_) {
				if (!peer.flights.empty() || peer.snapshot || peer.requested || peer.keepalive || peer.blocked || peer.matched != last_index() || peer.told != durable_.commit_index) { return false; }
		}
		return true;
	}
	void handle(Wake, Actions&) {}  // step() woke it
	// The node-pair detector: a follower whose leader is on `node` drops it and elects within its
	// election timeout, as on a missed heartbeat.
	void handle(LeaderGone gone, Actions& output) {
		if (!started_ || role_ != Role::Follower || gone.node == 0 || leader_node() != gone.node) { return; }
		leader_lost(output);
	}
	// Read leases keep the vote guard: only a leader's frame, a Start or leaving leadership moves it.
	void leader_lost(Actions& output) {
		if (held_) { follower(0, output); return; }
		follower(0, output); leader_contact_ = 0;
	}
	void handle(PeerLimits report, Actions&) {
		if (!report.incarnation || report.incarnation == configuration_.local) { return; }
		try { validate_limits(report.limits); } catch (const std::invalid_argument&) { return; }
		peer_limits_[report.incarnation] = report.limits; ++membership_version_;
	}
	// Commands are bound by the command limit in force; a Configuration entry only by its
	// encoding (maximum_membership_bytes), so lowering the limit cannot wedge a group (R16).
	static bool fits(const Entry& entry, const Limits& limits) {
		return retained_detail::payload_fits(entry.kind, entry.payload.size(), limits.command_bytes);
	}
	// What a recovered entry is checked against: the group's limits at its position, or the
	// ceilings where the group set none. A node's own limits govern what it admits from now
	// on, not what it already holds, so lowering them never stops it reopening.
	const Limits& recovered_limits(Index index) const {
		const auto& m = membership_at(index - 1);
		return m.limits ? *m.limits : ceilings;
	}
	// The limits an entry at `index` is checked against: those in force just before it.
	const Limits& limits_at(Index index) const { return limits_of(membership_at(index - 1)); }
	void note_truncate(Index from) { configs_.erase(configs_.lower_bound(from), configs_.end()); ++membership_version_; }
	void note_base(Index through) {
		++membership_version_;
		base_membership_ = membership_at(through);
		configs_.erase(configs_.begin(), configs_.upper_bound(through));
	}
	// The newest probe `peer` has not answered: one answer confirms every read admitted before it.
	Token needed_probe(NodeId peer) const {
		Token newest = 0;
		for (const auto& read : reads_) {
			if (acknowledged(read) < quorum() && !read.acknowledgements.contains(peer) && is_voter(peer)) { newest = read.probe; }
		}
		return newest;
	}
	// A read counts acknowledgements only from voters of the membership in force (D4).
	std::size_t acknowledged(const PendingRead& read) const {
		return std::size_t(std::count_if(read.acknowledgements.begin(), read.acknowledgements.end(), [&](NodeId id) { return is_voter(id); }));
	}
	std::size_t log_offset(Index index) const {
		if (index <= base_index_ || index > last_index()) { throw std::out_of_range("log index outside retained suffix"); }
		return static_cast<std::size_t>(index - base_index_ - 1);
	}
	const Entry& log_entry(Index index) const { return entries_.at(log_offset(index)); }
	Term log_term(Index index) const { return index == base_index_ ? base_term_ : log_entry(index).term; }
	// A received entry holding an unknown RFTM version is a refused frame, like damaged bytes.
	bool valid_entry(const Entry& entry) const {
		if (entry.index == 0 || entry.index == maximum || entry.term == 0) { return false; }
		try { return retained_detail::payload_valid(entry.kind, entry.payload, retained_.command_bytes); }
		catch (const kronuz::journal::Unsupported&) { return false; }
	}
	std::uint64_t deadline(std::uint64_t delay) const { return delay > maximum - now_ ? maximum : now_ + delay; }
	void reset_election() { election_deadline_ = deadline(election_delay_); }
	Token token() {
		if (next_token_ == maximum) { throw std::overflow_error("consensus token space exhausted; restart required"); }
		return ++next_token_;
	}
	void fence(std::string reason, Actions& output) {
		output.clear(); release_snapshots(SnapshotReleaseReason::Fenced, output);
		role_ = Role::Fenced; pending_.reset(); install_.reset(); reinstall_.reset(); peers_.clear(); reads_.clear(); forwarded_.clear();
		staged_.clear(); staged_bytes_ = 0;
		output.emplace_back(Fenced{std::move(reason)});
	}
	void follower(NodeId leader, Actions& deferred) {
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
	// A leader's read refused: a local one by Reject, a forwarded one by its answer.
	void refuse(const PendingRead& read, ReadIndexReply reason, Actions& output) {
		if (read.from) { output.emplace_back(Send{read.from, ReadIndexResponse{hard_.term, read.start, read.token, reason, 0}}); return; }
		output.emplace_back(Reject{read.request, reason == ReadIndexReply::Busy ? RejectReason::Busy : reason == ReadIndexReply::NotReady ? RejectReason::NotReady : RejectReason::NotLeader});
	}
	// A leader's batch with no log mutation of its own carries the staged proposals (Flow::pipeline).
	void persist(StorageBatch batch, Actions deferred, Actions& output, bool elected = false) {
		if (busy()) { throw std::logic_error("overlapping persistence"); }
		const auto proposals = batch.log || role_ != Role::Leader ? 0 : take_staged(batch, deferred, output);
		if (!batch.hard && !batch.log) { return; }  // a flush whose proposals were all refused
		if (std::exchange(term_record_, false) && !batch.hard) { batch.hard = hard_; }
		auto id = token();
		pending_.emplace(Pending{id, hard_, std::move(deferred), elected, std::nullopt, proposals, batch.log ? batch.log->replace_from : 0});
		output.emplace_back(Persist{id, std::move(batch)});
	}
	// Places the staged proposals at the log's end, in order, each checked as a lone proposal
	// would be; returns how many proposals the batch carries (a lazy leader's NoOp is not one).
	std::size_t take_staged(StorageBatch& batch, Actions& deferred, Actions& output) {
		std::vector<Entry> placed;
		std::size_t noops = 0;
		for (auto& proposal : staged_) {
			if (auto refused = proposal_refusal(proposal.command.size(), 0, 0)) { output.emplace_back(Reject{proposal.request, *refused}); continue; }
			// A lazy leader's NoOp goes ahead of its first accepted command, in the same batch.
			if (std::exchange(noop_deferred_, false)) {
				Entry noop{last_index() + 1, hard_.term, EntryKind::NoOp, {}}; entries_.push_back(noop); placed.push_back(std::move(noop)); noops = 1;
			}
			Entry entry{last_index() + 1, hard_.term, EntryKind::Command, std::move(proposal.command)};
			log_bytes_ += entry.payload.size(); entries_.push_back(entry); note_append(entry);
			deferred.emplace_back(ProposalPlaced{proposal.request, hard_.term, entry.index});
			placed.push_back(std::move(entry));
		}
		staged_.clear(); staged_bytes_ = 0;
		if (placed.empty()) { return 0; }
		if (hard_ != durable_) { batch.hard = hard_; }
		const Index first = placed.front().index; const std::size_t count = placed.size();
		batch.log = LogMutation{first, std::move(placed)};
		return count - noops;
	}
	// Refuses the staged proposals, which no batch carries: the node no longer leads.
	void drop_staged(RejectReason reason, Actions& output) {
		for (const auto& proposal : staged_) { output.emplace_back(Reject{proposal.request, reason}); }
		staged_.clear(); staged_bytes_ = 0;
	}
	void handle(Start start, Actions& output) {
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
	bool lone_voter() const {
		auto self = find_member(membership(), configuration_.local);
		return self && self->role == MemberRole::Voter && voter_count(membership()) == 1;
	}
	// Condition (1) (docs/mechanisms/lazy-noop.md): the lone voter whose durable commit is its last
	// index holds every committed entry, committed; and the NoOp fits beside a write in one batch.
	bool defers_noop(Index commit, Index last) const { return lone_voter() && commit == last && retained_.batch_entries >= 2; }
	// A Tick's clock: with read leases one earlier than a frame stepped since still counts, at the
	// Core's clock; false for a Tick to ignore.
	bool clock(const Tick& tick) {
		if ((!held_ && tick.now < now_) || tick.election_delay < timing_.election_min || tick.election_delay > timing_.election_max) { return false; }
		now_ = std::max(now_, tick.now); election_delay_ = tick.election_delay; return true;
	}
	void lease_tick(const Tick& tick, Actions& output) { if (clock(tick)) { lease_heartbeat(output); expire_reads(output); } }
	void handle(Tick tick, Actions& output) {
		if (busy()) { lease_tick(tick, output); return; }
		if (!clock(tick)) { return; }
		if (started_) { drive(output, true); }
		if (!busy() && !staged_.empty()) { persist(StorageBatch{}, {}, output); }  // after drive's sends
	}
	void handle(Persisted completion, Actions& output) {
		if (install_) {
			if (install_->published || completion.token != install_->token) { return; }
			auto& operation = *install_;
			if (operation.retain_suffix) {
				note_base(operation.boundary.index);
				if (base_membership_.members.empty() && operation.membership) { base_membership_ = *operation.membership; }
				auto count = static_cast<std::size_t>(operation.boundary.index - base_index_);
				log_bytes_ = entries_.suffix_bytes(count);
				entries_.erase_prefix(count);
			} else {
				entries_.clear(); log_bytes_ = 0; configs_.clear(); ++membership_version_;
				base_membership_ = operation.membership ? *operation.membership : fixed_membership(configuration_);
			}
			base_index_ = operation.boundary.index; base_term_ = operation.boundary.term;
			hard_ = durable_ = operation.hard; operation.published = true;
			output = std::move(operation.deferred);
			output.emplace_back(ActivateInstall{operation.token, operation.prepared, operation.boundary});
			return; // Application activation still owns the exclusive busy gate.
		}
		if (!pending_ || completion.token != pending_->token) { return; }
		auto completed = std::move(*pending_); pending_.reset(); durable_ = completed.hard;
		if (completed.checkpoint) {
			auto [through, term] = *completed.checkpoint;
			note_base(through);
			auto count = static_cast<std::size_t>(through - base_index_);
			log_bytes_ = entries_.suffix_bytes(count);
			entries_.erase_prefix(count);
			base_index_ = through; base_term_ = term;
		}
		output = std::move(completed.deferred);
		if (completed.elected) { become_leader(output); }
		if (!pending_) {
			advance_commit(output);
			if (!pending_) { deliver(output); ready_reads(output); drive(output, false); }
		}
	}
	void handle(StorageFault failure, Actions& output) { fence(std::move(failure.error), output); }
	std::optional<InstallRejectReason> install_rejection(const InstallPrepared& request) const {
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
	// The image a pending install request asked for: from its leader, in its term.
	bool asked_by(const InstallPrepared& request) const {
		return reinstall_ && reinstall_->leader == request.authenticated_peer && reinstall_->term == request.leader_term;
	}
	void handle(InstallPrepared request, Actions& output) {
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
	void handle(InstallActivated completion, Actions& output) {
		if (!install_ || !install_->published || completion.token != install_->token) { return; }
		if (delivered_through_) { fence("snapshot activation precedes outstanding application completion", output); return; }
		auto operation = std::move(*install_); install_.reset(); applied_ = operation.boundary.index; reset_election();
		output.emplace_back(InstallCompleted{operation.request, operation.prepared, operation.boundary});
		// A requested image completes as a repair: the epoch advances, and the committed entries
		// after the boundary are delivered from this replica's own log.
		if (operation.reinstall) { ++epoch_; output.emplace_back(RepairCompleted{operation.reinstall, operation.boundary, epoch_}); }
		deliver(output);
	}
	void handle(InstallActivationFailed failure, Actions& output) {
		if (install_ && install_->published && failure.token == install_->token) { fence(std::move(failure.error), output); }
	}
	void release_snapshots(SnapshotReleaseReason reason, Actions& output) {
		for (const auto& [id, peer] : peers_) { if (peer.snapshot) { output.emplace_back(SnapshotReleased{id, peer.snapshot->key, reason}); } }
	}
	void release_snapshot(NodeId id, Peer& peer, SnapshotReleaseReason reason, Actions& output, bool probe = false) {
		auto key = peer.snapshot->key; output.emplace_back(SnapshotReleased{id, key, reason}); peer.snapshot.reset();
		peer.keepalive.reset();
		// The peer answered for a whole image; a failed or stale transfer still owes it one.
		// CaughtUp means it no longer asked, so that image is not its one at this base.
		if (reason == SnapshotReleaseReason::CaughtUp || reason == SnapshotReleaseReason::Rejected) { peer.requested = false; }
		if (reason == SnapshotReleaseReason::Rejected) { peer.imaged = key.boundary.index; }
		peer.retry_after = deadline(timing_.rpc_timeout); peer.snapshot_retry_clock = now_;
		if (probe) { peer.next = std::max(peer.matched + 1, key.boundary.index + 1); peer.lacks_base = false; }
	}
	void handle(SnapshotSourceReady ready, Actions& output) {
		if (busy() || role_ != Role::Leader || !valid_snapshot_key(ready.key)) { return; }
		auto found = peers_.find(ready.peer); if (found == peers_.end()) { return; } auto& peer = found->second;
		if (!peer.snapshot || peer.snapshot->key != ready.key || peer.snapshot->phase != SnapshotPhase::AwaitSource || ready.key.leader_term != durable_.term) { return; }
		if (ready.key.boundary != LogBoundary{base_index_, base_term_}) { release_snapshot(ready.peer, peer, SnapshotReleaseReason::Stale, output); return; }
		peer.snapshot->phase = SnapshotPhase::Sending; peer.snapshot->active = now_; output.emplace_back(SnapshotTransmit{ready.peer, ready.key});
	}
	void handle(SnapshotTransferFailed failure, Actions& output) {
		if (busy() || role_ != Role::Leader || !valid_snapshot_key(failure.key)) { return; }
		auto found = peers_.find(failure.peer); if (found == peers_.end() || !found->second.snapshot || found->second.snapshot->key != failure.key) { return; }
		bool probe = found->second.snapshot->phase == SnapshotPhase::Sending;
		release_snapshot(failure.peer, found->second, SnapshotReleaseReason::Unavailable, output, probe);
	}
	// Progress stamps the flight at this clock; it ends only snapshot_timeout without any.
	void handle(SnapshotProgress progress, Actions&) {
		if (role_ != Role::Leader) { return; }
		auto found = peers_.find(progress.peer);
		if (found != peers_.end() && found->second.snapshot && found->second.snapshot->key == progress.key) { found->second.snapshot->active = now_; }
	}

	std::optional<RejectReason> checkpoint_rejection(const LocalCheckpoint& request) const {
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
	void handle(LocalCheckpoint request, Actions& output) {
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
	void handle(Failed failure, Actions& output) {
		if (failure.source == FailureSource::Storage) {
			if (install_) { if (install_->published || failure.token != install_->token) { return; } }
			else if (!pending_ || failure.token != pending_->token) { return; }
		} else if (failure.token != delivered_through_ || delivered_through_ == 0) { return; }
		fence(std::move(failure.error), output);
	}
	void handle(Repair request, Actions& output) {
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
	// A follower asks its leader for its image (docs/mechanisms/install-request.md).
	void handle(RequestInstall request, Actions& output) {
		auto reject = [&](RejectReason reason) { output.emplace_back(Reject{request.request, reason}); };
		if (!started_ || busy() || delivered_through_ || reinstall_) { reject(RejectReason::Busy); return; }
		if (role_ == Role::Leader) { reject(RejectReason::LeaderMustTransfer); return; }
		if (witness_self()) { reject(RejectReason::InvalidRepair); return; }
		if (role_ != Role::Follower || !leader_) { reject(RejectReason::NotLeader); return; }
		if (resting_) { wake(output); }
		reinstall_ = std::make_unique<Reinstall>(Reinstall{request.request, leader_, hard_.term, token(), now_, now_});
		output.emplace_back(Send{leader_, InstallRequest{hard_.term, reinstall_->token, base_boundary()}});
	}
	void drop_install(RejectReason reason, Actions& output) {
		output.emplace_back(Reject{reinstall_->request, reason}); reinstall_.reset();
	}
	// A pending request's next frame or end: unanswered, it is resent each heartbeat and fails
	// NotLeader after an election timeout; answered, it is asked again after snapshot_timeout
	// with no image admitted.
	std::uint64_t install_deadline() const {
		if (!reinstall_) { return maximum; }
		auto after = [](std::uint64_t base, std::uint64_t delay) { return delay > maximum - base ? maximum : base + delay; };
		const auto& r = *reinstall_;
		return r.started ? after(r.since, timing_.snapshot_timeout) : std::min(after(r.sent, timing_.heartbeat), after(r.since, timing_.election_max));
	}
	void ask_install(Actions& output) {
		if (!reinstall_ || now_ < install_deadline()) { return; }
		auto& r = *reinstall_;
		if (r.started) { r.started = false; r.since = now_; }
		else if (now_ - r.since >= timing_.election_max) { drop_install(RejectReason::NotLeader, output); deliver(output); return; }
		r.sent = now_;
		output.emplace_back(Send{r.leader, InstallRequest{r.term, r.token, base_boundary()}});
	}
	void handle(Applied completion, Actions& output) {
		if (completion.through <= applied_) { return; }
		if (completion.through != delivered_through_ || completion.through > durable_.commit_index) {
			fence("invalid application completion", output); return;
		}
		applied_ = completion.through; delivered_through_ = 0;
		if (!busy()) { deliver(output); }
		ready_reads(output);
	}
	void handle(ChangeMembership change, Actions& output) {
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
	// Whether a Configuration entry of `bytes` fits the retained log now, its control reserve included.
	bool configuration_fits(std::size_t bytes) const {
		const auto byte_cap = retained_.log_bytes;
		return last_index() < maximum - 1 && entries_.charged_entries() < std::min(limits_in_force().log_entries, retained_.log_entries) &&
			entries_.charged_bytes() <= byte_cap && bytes <= byte_cap - entries_.charged_bytes();
	}
	void propose_membership(RequestId request, const Membership& next, Actions& output) {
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
	// D6: the target must be a voter, not a witness or learner, of the membership in force.
	void handle(TransferLeadership request, Actions& output) {
		auto reject = [&](RejectReason reason) { output.emplace_back(Reject{request.request, reason}); };
		if (busy() || transfer_) { reject(RejectReason::Busy); return; }
		if (!started_ || role_ != Role::Leader) { reject(RejectReason::NotLeader); return; }
		auto target = find_member(membership(), request.target);
		if (request.target == configuration_.local || !target || target->role != MemberRole::Voter || !peers_.contains(request.target)) {
			reject(RejectReason::InvalidTarget); return;
		}
		start_transfer(request.target, output);
	}
	void start_transfer(NodeId target, Actions& output) {
		transfer_ = std::make_unique<Transfer>(Transfer{target, token(), deadline(timing_.election_max)});
		auto& peer = peers_.at(target);
		if (peer.next <= last_index()) { replicate(target, peer, output, needed_probe(target)); }
		timeout_now(output);
	}
	// The most caught-up data voter of the membership in force among those that answered
	// since this node became leader and within the election timeout (D4, D9).
	std::optional<NodeId> handoff_target() const {
		std::optional<NodeId> best; Index matched = 0;
		for (const auto& [id, peer] : peers_) {
			auto member = find_member(membership(), id);
			auto answer = answered_.find(id);
			const bool live = answer != answered_.end() && now_ - answer->second < timing_.election_max && answer->second > leadership_start_;
			if (member && member->role == MemberRole::Voter && live && (!best || peer.matched > matched)) { best = id; matched = peer.matched; }
		}
		return best;
	}
	bool witness_self() const {
		auto self = find_member(membership(), configuration_.local);
		return self && self->role == MemberRole::Witness;
	}
	// Sends TimeoutNow once the target has matched the leader's last index.
	void timeout_now(Actions& output) {
		if (!transfer_ || transfer_->sent || role_ != Role::Leader) { return; }
		auto found = peers_.find(transfer_->target);
		if (found == peers_.end() || found->second.matched != last_index()) { return; }
		// Read leases: the transferred vote skips every guard, so it waits out the leases granted.
		if (now_ < timeout_after_) { return; }
		transfer_->sent = transfer_->left = true;
		output.emplace_back(Send{transfer_->target, TimeoutNow{hard_.term, last_index(), transfer_->token}});
	}
	// A proposal joins the staged batch (docs/DRIVER.md, Pipelined proposals): persisted at once
	// when nothing persists, else with the leader's next batch.
	void handle(Propose proposal, Actions& output) {
		if (!takes(proposal.command.size())) {
			output.emplace_back(Reject{proposal.request, RejectReason::Busy});
			if (!busy()) { persist(StorageBatch{}, {}, output); }
			return;
		}
		if (auto refused = proposal_refusal(proposal.command.size(), staged_.size(), staged_bytes_)) { output.emplace_back(Reject{proposal.request, *refused}); return; }
		staged_bytes_ += proposal.command.size(); staged_.push_back(std::move(proposal));
		if (!busy()) { persist(StorageBatch{}, {}, output); }
	}
	// Why a proposal of `bytes` is refused with `entries` and `bytes_before` placed ahead of it.
	std::optional<RejectReason> proposal_refusal(std::size_t bytes, std::size_t entries, std::size_t bytes_before) const {
		if (!started_ || role_ != Role::Leader || witness_self()) { return RejectReason::NotLeader; }  // D9: a witness never proposes
		if (transfer_) { return RejectReason::Busy; }
		const auto& limits = limits_in_force();
		if (bytes > wire_limits().command_bytes) { return RejectReason::TooLarge; }
		if (last_index() - durable_.commit_index + entries >= limits.uncommitted_entries) { return RejectReason::Busy; }
		// A lowered retained-log limit blocks proposals until checkpoints bring usage under it.
		auto entry_cap = std::min(limits.log_entries, retained_.log_entries);
		auto byte_cap = std::min(limits.log_bytes, retained_.log_bytes);
		// A deferred NoOp takes its place ahead of the first command, as an elected one would have.
		const auto charged_entries = entries_.charged_entries() + entries + noop_deferred_, charged_bytes = entries_.charged_bytes() + bytes_before;
		if (last_index() + entries + noop_deferred_ >= maximum - 1 || limits.control_entries >= entry_cap || charged_entries >= entry_cap - limits.control_entries || charged_bytes > byte_cap || bytes > byte_cap - charged_bytes) {
			return RejectReason::LogFull;
		}
		return std::nullopt;
	}
	void handle(Read read, Actions& output) {
		if (busy()) { output.emplace_back(Reject{read.request, RejectReason::Busy}); return; }
		if (!started_ || witness_self()) { output.emplace_back(Reject{read.request, RejectReason::NotLeader}); return; }
		if (role_ != Role::Leader) { forward(read, output); return; }
		for (const auto& pending : reads_) {
			if (!pending.from && pending.request == read.request) { output.emplace_back(Reject{read.request, RejectReason::DuplicateRequest}); return; }
		}
		admit_read(PendingRead{read.request, 0, hard_.term, durable_.commit_index, {configuration_.local}}, output);
	}
	// A leader's read, local or forwarded: refused before an entry of its term commits (a lazy
	// leader's while an earlier-term entry sits above its commit) and at limits.reads; else
	// confirmed by a probe sent after its admission.
	void admit_read(PendingRead read, Actions& output) {
		if (!reads_at_commit()) { refuse(read, ReadIndexReply::NotReady, output); return; }
		if (reads_.size() >= limits_in_force().reads) { refuse(read, ReadIndexReply::Busy, output); return; }
		read.probe = token();
		reads_.push_back(std::move(read));  // counted while a voter
		// Preserve data/probe correlation. Later reads queue behind the oldest
		// pending probe; each quorum observation must follow its admission.
		// A read admitted while persisting (a lease step) sends its probe at the next drive.
		for (auto& [id, peer] : peers_) {
			auto needed = needed_probe(id);
			if (!busy() && peer.flights.empty() && needed) { replicate(id, peer, output, needed); }
		}
		ready_reads(output);
	}
	// The commit index answers a read: an entry of the leader's term is committed, or the leader
	// is lazy (condition (1) held at its election) and its commit is its last index.
	bool reads_at_commit() const {
		const auto commit = durable_.commit_index;
		if (commit != 0 && log_term(commit) == hard_.term) { return true; }
		return noop_deferred_ && commit == last_index();
	}
	// Read leases (docs/mechanisms/read-lease.md). l_L = (E - d)(1 - rho) / (1 + rho), rounded
	// down, on the leader's clock: a quorum's vote guards hold E on theirs from after its anchor.
	std::uint64_t lease_length() const {
		const auto span = timing_.election_min - lease_rounding, up = million + timing_.lease_drift, down = million - timing_.lease_drift;
		return span / up * down + span % up * down / up;
	}
	// A leader records an append only while the commit index answers reads, and only with a
	// start nonce, which names its rpcs across a reopen.
	bool recording() const { return held_ && start_ && reads_at_commit(); }
	// s_q: the quorum-th newest anchor among the voters of the membership in force, the leader's
	// own clock among them while it is one; none while the commit index does not answer reads, a
	// transfer is in progress, or the lease is past.
	std::optional<LeaderLease> leader_lease() const {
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
	// The grant an append to `peer` carries: what is left of the leader's lease, echoing the
	// peer's newest answer. A TimeoutNow waits until E - d past the newest anchor granted with.
	LeaseGrant grant(const Peer& peer) {
		if (!held_ || !start_ || !peer.echo) { return {}; }
		auto lease = leader_lease();
		if (!lease) { return {peer.echo, 0, 0}; }
		timeout_after_ = std::max(timeout_after_, lease->anchor + timing_.election_min - lease_rounding);
		return {peer.echo, lease->until - now_, lease->index};
	}
	// An answer in this term to an append of this start: the follower stepped it after its send,
	// so its guard holds from then; a recorded one anchors the leader's lease.
	void credit(Peer& peer, const Flight& flight) {
		if (!flight.recorded) { return; }
		const std::pair anchor{flight.sent, flight.commit};
		if (!peer.anchor || *peer.anchor < anchor) { peer.anchor = anchor; }
	}
	// The follower's lease state for its leader in its term, emptied when either changes.
	FollowerLease& follower_lease() {
		auto& lease = *held_;
		if (lease.term != hard_.term || lease.leader != leader_) {
			lease.term = hard_.term; lease.leader = leader_; lease.ring = {}; lease.next = 0; lease.newest.clear(); lease.entries.clear();
		}
		return lease;
	}
	// A grant from the current leader in its term adds (index, a + remaining - d), `a` this
	// follower's answer to the rpc it echoes: an answer the leader had before it granted.
	void take_grant(const AppendRequest& request) {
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
	// Each first answer to an rpc of the current leader goes into the ring, with the time of its
	// step; true for it. A duplicate or reordered append, at or below the newest rpc answered of its
	// start, answers later than the answer its leader may have counted: it joins nothing.
	bool record_answer(const AppendRequest& request) {
		if (!held_) { return false; }
		auto& lease = follower_lease();
		auto seen = std::find_if(lease.newest.begin(), lease.newest.end(), [&](const auto& n) { return n.first == request.start; });
		if (seen != lease.newest.end() && request.rpc <= seen->second) { return false; }
		if (seen == lease.newest.end()) { lease.newest.emplace_back(request.start, request.rpc); } else { seen->second = request.rpc; }
		lease.ring[lease.next++ % lease_ring] = LeaseAnswer{request.start, request.rpc, now_};
		return true;
	}
	// An answer that acknowledges only the durable log (a refusal acknowledges nothing) goes at once
	// when `now` takes it; one past it waits in `output` for the batch's persistence, and the rpc's
	// first answer also goes at once for the durable prefix. The durable log ends below the batch's
	// mutation: nothing else persists during a step.
	void respond(NodeId leader, const AppendRequest& request, AppendResponse response, const StorageBatch& batch, Actions& output, Actions* now) {
		response.start = request.start;
		const bool first = record_answer(request);
		if (now) {
			const Index durable = batch.log ? batch.log->replace_from - 1 : last_index();
			if (!response.success || response.matched <= durable) { now->emplace_back(Send{leader, std::move(response)}); return; }
			if (first) { now->emplace_back(Send{leader, AppendResponse{response.term, response.rpc, true, durable, durable + 1, response.read_probe, std::nullopt, response.start}}); }
		}
		output.emplace_back(Send{leader, std::move(response)});
	}
	// The durable log's last index this log shares: below an outstanding mutation's first index.
	Index durable_last() const noexcept { return pending_ && pending_->log_from ? pending_->log_from - 1 : last_index(); }
	// Read leases: a follower's lease step of its leader's append in a durable term (read-lease.md,
	// "The lease step"): the contact and the grant, and the rpc's first answer capped at the durable
	// log. A refusal answers only an append without entries: an earlier one still waiting for its
	// step may extend the log it checks. True when its step would add nothing: below the base, the
	// refusal alone (the base only rises); else every entry present, no commit to learn, a witness's
	// truncation bound kept (only a witness reads it), and the answer whole.
	bool lease_append(NodeId source, const AppendRequest& request, Actions& output) {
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
	// The host's request for the deferred NoOp (lazy-noop.md): placed like a proposal; Current
	// once the term has its entry.
	void handle(AppendNoOp request, Actions& output) {
		auto reject = [&](RejectReason reason) { output.emplace_back(Reject{request.request, reason}); };
		if (busy()) { reject(RejectReason::Busy); return; }
		if (!started_ || role_ != Role::Leader || witness_self()) { reject(RejectReason::NotLeader); return; }
		if (!noop_deferred_) { reject(RejectReason::Current); return; }
		Actions deferred; deferred.emplace_back(ProposalPlaced{request.request, hard_.term, last_index() + 1});
		if (!append_noop(std::move(deferred), output)) { reject(RejectReason::LogFull); return; }
		if (resting_) { wake(output); }  // at rest it replicates nothing: its learners need the NoOp
	}
	// A follower's read goes to its leader (docs/mechanisms/follower-read.md); a host that
	// gave no start nonce keeps the follower's reads refused.
	void forward(const Read& read, Actions& output) {
		if (role_ != Role::Follower || !leader_ || !start_) { output.emplace_back(Reject{read.request, RejectReason::NotLeader}); return; }
		for (const auto& pending : forwarded_) {
			if (pending.request == read.request) { output.emplace_back(Reject{read.request, RejectReason::DuplicateRequest}); return; }
		}
		if (forwarded_.size() >= limits_in_force().reads) { output.emplace_back(Reject{read.request, RejectReason::Busy}); return; }
		if (resting_) { wake(output); }
		forwarded_.push_back(ForwardedRead{read.request, token(), hard_.term, leader_, now_});
		output.emplace_back(Send{leader_, ReadIndexRequest{hard_.term, start_, forwarded_.back().token}});
	}
	// One deadline from the send to the apply: election_max (review V4).
	std::uint64_t forwarded_deadline() const {
		auto at = maximum;
		for (const auto& read : forwarded_) { at = std::min(at, read.sent > maximum - timing_.election_max ? maximum : read.sent + timing_.election_max); }
		return at;
	}
	void expire_reads(Actions& output) {
		std::erase_if(forwarded_, [&](const ForwardedRead& read) {
			if (now_ - read.sent < timing_.election_max) { return false; }
			output.emplace_back(Reject{read.request, RejectReason::NotLeader}); return true;
		});
	}
	void handle(Receive receive, Actions& output) {
		if (held_) { now_ = std::max(now_, receive.at); }  // without leases only a Tick moves the clock
		// Any authenticated incarnation of the group (D5): a follower can lag the membership
		// that made its sender leader; terms and the log comparison decide.
		if (!started_ || busy() || receive.authenticated_peer == configuration_.local || receive.authenticated_peer == 0) { return; }
		if (!retained_detail::receive_usage(receive, retained_)) { return; }
		if (!std::visit([&](const auto& message) { return valid(message); }, receive.message)) { return; }
		// A pre-vote request names the term its sender would campaign at: answered without
		// changing this node's term or ballot (Track C, D7).
		if (auto request = std::get_if<PreVoteRequest>(&receive.message)) { answer_prevote(receive.authenticated_peer, *request, output); return; }
		// Gone ends its sender's leadership in its own term only, as LeaderGone; it never raises a term.
		if (auto gone = std::get_if<Gone>(&receive.message)) {
			if (role_ == Role::Follower && leader_ == receive.authenticated_peer && gone->term == hard_.term) { leader_lost(output); }
			return;
		}
		// The leader-contact guard: a voter that heard from a current leader within
		// election_min ignores a vote request unless it comes from a leadership transfer.
		if (auto request = std::get_if<VoteRequest>(&receive.message); request && !request->transfer && heard_from_leader()) { return; }
		auto incoming_term = std::visit([](const auto& message) { return message.term; }, receive.message);
		bool changed = incoming_term > hard_.term;
		Actions deferred;
		if (changed) {
			hard_.term = incoming_term; hard_.voted_for.reset(); follower(0, deferred);
		}
		StorageBatch batch;
		const bool append = std::holds_alternative<AppendRequest>(receive.message);
		// Read leases: in a durable term an append's answer goes at once for what the durable log
		// holds; the rest of it after the persistence (read-lease.md, "The lease step").
		Actions answers, *now = held_ && !changed && hard_.term == durable_.term ? &answers : nullptr;
		if (append) { receive_append(receive.authenticated_peer, std::move(std::get<AppendRequest>(receive.message)), batch, deferred, now); }
		else { std::visit([&](auto&& message) { receive_message(receive.authenticated_peer, std::move(message), batch, deferred); }, std::move(receive.message)); }
		// D15: merged appends from the same leader, staged into the same batch.
		for (auto& more : receive.more) {
			if (!append || !valid(more) || more.term != hard_.term) { break; }
			receive_append(receive.authenticated_peer, std::move(more), batch, deferred, now);
		}
		if (changed || hard_ != durable_) { batch.hard = hard_; }
		if (batch.hard || batch.log) { persist(std::move(batch), std::move(deferred), output); }
		else { output = std::move(deferred); }
		for (auto& answer : answers) { output.push_back(std::move(answer)); }
		if (!pending_) {
			advance_commit(output);
			if (!pending_) { deliver(output); ready_reads(output); }
		}
		if (prevote_ && prevotes_.size() >= quorum() && role_ != Role::Leader && !busy()) { campaign(output); }
		if (std::exchange(timed_out_, false) && role_ == Role::Follower && !busy()) { campaign(output, true); }
	}
	void answer_prevote(NodeId source, const PreVoteRequest& request, Actions& output) {
		bool grant = request.term > hard_.term && !heard_from_leader() && log_up_to_date(request.last_index, request.last_term);
		output.emplace_back(Send{source, PreVoteResponse{hard_.term, request.term, grant}});
	}
	// Read leases: frames whose full step needs no storage, so a lease step steps them whole: a
	// pre-vote (answered, never changing the term), a read's index request or its answer in a term
	// at or below this node's (one of a later term raises the term, which persists).
	bool storage_free(const Message& message) const {
		if (std::holds_alternative<PreVoteRequest>(message)) { return true; }
		if (auto request = std::get_if<ReadIndexRequest>(&message)) { return request->term <= hard_.term; }
		if (auto response = std::get_if<ReadIndexResponse>(&message)) { return response->term <= hard_.term; }
		return false;
	}
	void step_storage_free(NodeId source, const Message& message, Actions& output) {
		StorageBatch unused;
		if (auto request = std::get_if<PreVoteRequest>(&message)) { answer_prevote(source, *request, output); return; }
		if (auto request = std::get_if<ReadIndexRequest>(&message)) { receive_message(source, *request, unused, output); }
		if (auto response = std::get_if<ReadIndexResponse>(&message)) { receive_message(source, *response, unused, output); }
		ready_reads(output);
	}
	bool valid(const VoteRequest& request) const { return request.term > 0 && request.last_index < maximum && request.last_term <= request.term && ((request.last_index == 0) == (request.last_term == 0)); }
	bool valid(const PreVoteRequest& request) const { return valid(VoteRequest{request.term, request.last_index, request.last_term}); }
	bool valid(const PreVoteResponse& response) const { return response.request_term > 0; }
	bool valid(const TimeoutNow& request) const { return request.term > 0 && request.token > 0 && request.last_index < maximum; }
	bool valid(const Gone& gone) const { return gone.term > 0; }
	bool valid(const InstallRequest& request) const {
		return request.term > 0 && request.request > 0 && request.base.index < maximum && request.base.term <= request.term && ((request.base.index == 0) == (request.base.term == 0));
	}
	bool valid(const ReadIndexRequest& request) const { return request.term > 0 && request.start > 0 && request.token > 0; }
	bool valid(const ReadIndexResponse& response) const {
		return response.term > 0 && response.start > 0 && response.token > 0 && static_cast<unsigned>(response.result) <= static_cast<unsigned>(ReadIndexReply::NotLeader) &&
			(response.result == ReadIndexReply::Ready) == (response.index > 0) && response.index < maximum;
	}
	bool valid(const InstallRequestResponse& response) const {
		return response.term > 0 && response.request > 0 && static_cast<unsigned>(response.result) <= static_cast<unsigned>(InstallRequestReply::NotMember);
	}
	bool log_up_to_date(Index index, Term term) const {
		return term > log_term(last_index()) || (term == log_term(last_index()) && index >= last_index());
	}
	// A leader is a current leader too: it refuses pre-votes and ignores untransferred votes,
	// so a rejoining node cannot depose it (D7); CheckQuorum removes a leader cut off.
	// A follower at rest wakes on another member's (pre-)vote, and the wake holds its leader
	// current (wake()); its leader's own campaign does not wake it, so it is answered.
	// With read leases this is the vote guard (read-lease.md): election_min past the newest of a
	// current leader's frame, its Start and its leadership, known leader or not.
	bool heard_from_leader() const {
		if (held_) { return role_ == Role::Leader || now_ - leader_contact_ < timing_.election_min; }
		return role_ == Role::Leader || (role_ == Role::Follower && leader_ != 0 && now_ - leader_contact_ < timing_.election_min);
	}
	bool valid(const VoteResponse&) const { return true; }
	bool valid(const SnapshotResponse& response) const { return valid_snapshot_response(response); }
	bool valid(const AppendResponse& response) const {
		return response.rpc != 0 && response.matched < maximum && response.next_hint > 0 &&
			(!response.compacted || (!response.success && response.compacted->index > 0 && response.compacted->index < maximum &&
				response.compacted->term > 0 && response.compacted->term <= response.term && response.next_hint == response.compacted->index + 1));
	}
	bool valid(const AppendRequest& request) const {
		if (request.term == 0 || request.rpc == 0 || request.previous >= maximum || request.previous_term > request.term ||
			((request.previous == 0) != (request.previous_term == 0)) || request.entries.size() > retained_.batch_entries ||
			request.entries.size() >= maximum - request.previous) { return false; }
		Index index = request.previous; Term term = request.previous_term; std::size_t bytes = 0;
		for (const auto& entry : request.entries) {
			if (!valid_entry(entry) || entry.index != ++index || entry.term < term || entry.term > request.term ||
				entry.payload.size() > retained_.batch_bytes - bytes) { return false; }
			bytes += entry.payload.size(); term = entry.term;
		}
		return true;
	}
	void receive_message(NodeId source, VoteRequest request, StorageBatch&, Actions& output) {
		bool grant = request.term == hard_.term && (!hard_.voted_for || *hard_.voted_for == source) && log_up_to_date(request.last_index, request.last_term);
		if (grant) { hard_.voted_for = source; reset_election(); }
		output.emplace_back(Send{source, VoteResponse{hard_.term, grant}});
	}
	void receive_message(NodeId, PreVoteRequest, StorageBatch&, Actions&) {}  // answered in handle(Receive)
	// D6: act once per token, only as the sender's caught-up follower in its term, and only
	// as a voter (never a witness or learner); handle(Receive) campaigns after settling.
	void receive_message(NodeId source, TimeoutNow request, StorageBatch&, Actions&) {
		auto self = find_member(membership(), configuration_.local);
		if (request.term != hard_.term || role_ != Role::Follower || leader_ != source || request.last_index != last_index() ||
			!self || self->role != MemberRole::Voter || acted_timeout_ == std::pair{source, request.token}) { return; }
		acted_timeout_ = {source, request.token}; timed_out_ = true;
	}
	void receive_message(NodeId, Gone, StorageBatch&, Actions&) {}  // handled in handle(Receive)
	// A leader ships at most one image per requester per leader base: `imaged` records the base
	// of the image the peer last installed or rejected, and a leader change drops it with the peer.
	void receive_message(NodeId source, InstallRequest request, StorageBatch&, Actions& output) {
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
	void receive_message(NodeId source, InstallRequestResponse response, StorageBatch&, Actions& output) {
		if (!reinstall_ || response.request != reinstall_->token || source != reinstall_->leader || response.term != reinstall_->term) { return; }
		switch (response.result) {
		case InstallRequestReply::Started: case InstallRequestReply::InFlight: reinstall_->started = true; reinstall_->since = now_; return;
		case InstallRequestReply::Current: drop_install(RejectReason::Current, output); return;
		case InstallRequestReply::NotLeader: drop_install(RejectReason::NotLeader, output); return;
		case InstallRequestReply::NotMember: drop_install(RejectReason::InvalidRepair, output); return;
		}
	}
	// A forwarded read is one more PendingRead; a resend of one pending is answered once.
	void receive_message(NodeId source, ReadIndexRequest request, StorageBatch&, Actions& output) {
		PendingRead read{0, 0, hard_.term, durable_.commit_index, {configuration_.local}, source, request.start, request.token};
		if (role_ != Role::Leader || request.term != hard_.term || witness_self()) { refuse(read, ReadIndexReply::NotLeader, output); return; }
		for (const auto& pending : reads_) {
			if (pending.from == source && pending.start == request.start && pending.token == request.token) { return; }
		}
		admit_read(std::move(read), output);
	}
	// Only the answer to a pending read of this start counts: from the leader asked, in the
	// read's term, while that term and leader stand (review V1).
	void receive_message(NodeId source, ReadIndexResponse response, StorageBatch&, Actions& output) {
		if (response.start != start_ || role_ != Role::Follower) { return; }
		auto read = std::find_if(forwarded_.begin(), forwarded_.end(), [&](const ForwardedRead& r) { return r.token == response.token; });
		if (read == forwarded_.end() || read->index || source != read->leader || response.term != read->term || hard_.term != read->term || leader_ != read->leader) { return; }
		switch (response.result) {
		case ReadIndexReply::Ready: read->index = response.index; return;  // ready_reads completes it once applied
		case ReadIndexReply::NotReady: output.emplace_back(Reject{read->request, RejectReason::NotReady}); break;
		case ReadIndexReply::Busy: output.emplace_back(Reject{read->request, RejectReason::Busy}); break;
		case ReadIndexReply::NotLeader: output.emplace_back(Reject{read->request, RejectReason::NotLeader}); break;
		}
		forwarded_.erase(read);
	}
	void receive_message(NodeId source, PreVoteResponse response, StorageBatch&, Actions& output) {
		if (!prevote_ || response.request_term != prevote_ || !response.granted || role_ == Role::Leader || !is_voter(source)) { return; }
		prevotes_.insert(source);  // handle(Receive) campaigns once the quorum is in and nothing persists
	}
	void receive_message(NodeId source, VoteResponse response, StorageBatch&, Actions& output) {
		if (response.term != hard_.term || role_ != Role::Candidate || !response.granted || !is_voter(source)) { return; }
		grants_.insert(source);
		if (grants_.size() >= quorum()) { become_leader(output); }
	}
	void receive_message(NodeId source, AppendRequest request, StorageBatch& batch, Actions& output) { receive_append(source, std::move(request), batch, output, nullptr); }
	// `now`: where an answer for what the durable log holds goes at once; null defers every answer.
	void receive_append(NodeId source, AppendRequest request, StorageBatch& batch, Actions& output, Actions* now) {
		if (request.term < hard_.term) {
			output.emplace_back(Send{source, AppendResponse{hard_.term, request.rpc, false, 0, last_index() + 1, request.read_probe, std::nullopt, request.start}}); return;
		}
		follower(source, output); leader_contact_ = now_;
		if (held_) { take_grant(request); }  // before this frame's own answer joins the ring
		acknowledge_at_ = std::max(acknowledge_at_, deadline(timing_.heartbeat));  // re-acknowledged after a silent interval
		if (base_index_ && (request.previous < base_index_ || (request.previous == base_index_ && request.previous_term != base_term_))) {
			respond(source, request, AppendResponse{hard_.term, request.rpc, false, 0, base_index_ + 1, request.read_probe, LogBoundary{base_index_, base_term_}}, batch, output, now); return;
		}
		if (request.previous > last_index() || log_term(request.previous) != request.previous_term) {
			auto hint = request.previous < base_index_ ? base_index_ + 1 : (request.previous > last_index() ? last_index() + 1 : request.previous);
			respond(source, request, AppendResponse{hard_.term, request.rpc, false, 0, hint, request.read_probe}, batch, output, now); return;
		}
		for (const auto& entry : request.entries) {
			if (entry.index <= last_index() && log_entry(entry.index).term == entry.term && log_entry(entry.index) != entry) {
				throw std::runtime_error("same-index same-term content conflict");
			}
		}
		std::size_t first = 0;
		while (first < request.entries.size() && request.entries[first].index <= last_index() &&
			log_entry(request.entries[first].index) == request.entries[first]) { ++first; }
		if (first < request.entries.size()) {
			auto replace_from = request.entries[first].index;
			if (replace_from <= hard_.commit_index) {
				// Honest peers can never conflict with committed state. Fail closed.
				throw std::runtime_error("conflict with committed log prefix");
			}
			auto retained_bytes = log_bytes_ - entries_.suffix_bytes(static_cast<std::size_t>(replace_from - base_index_ - 1));
			auto additional = request.entries.size() - first;
			// R16: each entry against the limits in force at its position; retention against
			// the wider of those before and after the request's configurations.
			Limits running = limits_at(replace_from), widest = running;
			for (std::size_t i = first; i < request.entries.size(); ++i) {
				const auto& entry = request.entries[i];
				if (!fits(entry, running)) {
					respond(source, request, AppendResponse{hard_.term, request.rpc, false, 0, replace_from, request.read_probe}, batch, output, now); return;
				}
				if (entry.kind == EntryKind::Configuration) {
					if (auto m = decode_membership(entry.payload); m.limits) { running = *m.limits; }
					widest.log_entries = std::max(widest.log_entries, running.log_entries); widest.log_bytes = std::max(widest.log_bytes, running.log_bytes);
				}
			}
			widest.log_entries = std::min(widest.log_entries, retained_.log_entries);
			widest.log_bytes = std::min(widest.log_bytes, retained_.log_bytes);
			if (replace_from - base_index_ - 1 > widest.log_entries || additional > widest.log_entries - (replace_from - base_index_ - 1)) {
				respond(source, request, AppendResponse{hard_.term, request.rpc, false, 0, replace_from, request.read_probe}, batch, output, now); return;
			}
			for (std::size_t i = first; i < request.entries.size(); ++i) {
				if (retained_bytes > widest.log_bytes || request.entries[i].payload.size() > widest.log_bytes - retained_bytes) {
					respond(source, request, AppendResponse{hard_.term, request.rpc, false, 0, replace_from, request.read_probe}, batch, output, now); return;
				}
				retained_bytes += request.entries[i].payload.size();
			}
			std::size_t incoming_bytes = 0;
			for (std::size_t i = first; i < request.entries.size(); ++i) { incoming_bytes += request.entries[i].payload.size(); }
			// Overflow-free charged bounds include one reserved replacement RPC.
			if (entries_.charged_entries() > retained_.log_entries || additional > retained_.batch_entries ||
				entries_.charged_bytes() > retained_.log_bytes || incoming_bytes > retained_.batch_bytes) {
				respond(source, request, AppendResponse{hard_.term, request.rpc, false, 0, replace_from, request.read_probe}, batch, output, now); return;
			}
			std::vector<Entry> suffix(request.entries.begin() + static_cast<std::ptrdiff_t>(first), request.entries.end());
			entries_.resize(static_cast<std::size_t>(replace_from - base_index_ - 1)); note_truncate(replace_from);
			for (const auto& entry : suffix) { entries_.push_back(entry); note_append(entry); } log_bytes_ = retained_bytes;
			stage(batch, replace_from, std::move(suffix));
		}
		auto verified = request.previous + request.entries.size();
		// The current leader's report, within what this witness verified and the leader
		// committed; a later leader may report less, and the bound follows it down.
		witness_bound_ = std::min({request.data_matched, verified, request.commit});
		hard_.commit_index = std::max(hard_.commit_index, std::min(request.commit, verified));
		// Quiescence: the leader's commit covers this whole log, so its next frame may be long off;
		// never under a leader whose removal is in force or pending, which steps down unheard.
		const auto& committed = committed_membership();
		resting_ = timing_.quiesce && request.commit >= verified && verified == last_index() && committed == membership() &&
			votes_in(committed, source) && committed.leaving != source && !reinstall_ && forwarded_.empty();
		respond(source, request, AppendResponse{hard_.term, request.rpc, true, verified, verified + 1, request.read_probe}, batch, output, now);
	}
	// Adds a log mutation to a step's batch: a later one starts within or right after the
	// entries already staged (the log in memory includes them), and replaces from there.
	static void stage(StorageBatch& batch, Index replace_from, std::vector<Entry> suffix) {
		if (!batch.log || replace_from <= batch.log->replace_from) {
			batch.log = LogMutation{replace_from, std::move(suffix)};
			return;
		}
		auto& log = *batch.log;
		const auto keep = static_cast<std::size_t>(replace_from - log.replace_from);
		if (keep > log.entries.size()) { throw std::logic_error("staged appends must be contiguous"); }
		log.entries.resize(keep);
		for (auto& e : suffix) { log.entries.push_back(std::move(e)); }
	}
	// A leader's answer in its term, the part the lease reads: CheckQuorum, the echo and the anchor
	// credit (read-lease.md, "The lease step"). True when nothing else of it is left for its step:
	// no such peer, a keepalive's, a flight's that matches nothing more (another probe, or
	// `matched != through`), or a superseded flight's failure. With a lease, also a superseded
	// success that acks no probe and nothing past `matched`: the told/woke marks it skips are
	// quiescence's, which a lease rules out.
	bool credit_answer(NodeId source, const AppendResponse& response) {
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
	void receive_message(NodeId source, AppendResponse response, StorageBatch&, Actions& output) { receive_answer(source, response, output); }
	void receive_answer(NodeId source, const AppendResponse& response, Actions& output) {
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
	// A success in this term: the follower holds this log through `matched`, so each flight
	// ending there is done; later ones stay in flight.
	void acknowledge(NodeId source, Peer& peer, Index matched, Actions& output) {
		peer.matched = std::max(peer.matched, matched);
		while (!peer.flights.empty() && peer.flights.front().through <= peer.matched) { peer.window -= peer.flights.front().bytes; peer.flights.erase(peer.flights.begin()); }
		peer.next = std::max(peer.next, peer.matched + 1);
		if (peer.flights.empty() || peer.flights.front().previous <= peer.matched) { peer.verified = true; }
		if (!peer.blocked) { peer.retry_after = 0; }
		if (transfer_ && transfer_->target == source) { timeout_now(output); }
	}
	// A frame carrying `probe` left after every read whose probe is at or below it was admitted.
	void acknowledge_read(NodeId source, Token probe) {
		if (!probe) { return; }
		for (auto& read : reads_) { if (read.probe <= probe && read.term == hard_.term) { read.acknowledgements.insert(source); } }
	}
	void receive_message(NodeId source, SnapshotResponse response, StorageBatch&, Actions& output) {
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

	// `tick`: an admitted Tick drives, whose admission funds a campaign or a due D3 removal.
	void drive(Actions& output, bool tick) {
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
	void campaign(Actions& output, bool transfer = false) {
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
	void become_leader(Actions& output) {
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
	// The term's NoOp, in a batch of its own; false, appending nothing, with no room for it.
	bool append_noop(Actions deferred, Actions& output) {
		if (last_index() >= maximum - 1 || entries_.charged_entries() >= std::min(limits_in_force().log_entries, retained_.log_entries)) { return false; }
		noop_deferred_ = false;
		Entry noop{last_index() + 1, hard_.term, EntryKind::NoOp, {}}; entries_.push_back(noop);
		persist(StorageBatch{std::nullopt, LogMutation{noop.index, {noop}}}, std::move(deferred), output);
		return true;
	}
	// Leads this term from now: every replica from the next index, CheckQuorum's window afresh,
	// a heartbeat due at once.
	void lead() {
		role_ = Role::Leader; leader_ = configuration_.local; peers_.clear(); grants_.clear(); answered_.clear(); transfer_.reset();
		leadership_start_ = now_; handed_off_ = false; resting_ = false; timeout_after_ = 0;
		for (NodeId replica : replicas()) {
			peers_.emplace(replica, Peer{last_index() + 1, 0, {}});
			if (is_voter(replica)) { answered_[replica] = now_; }
		}
		heartbeat_deadline_ = now_;
	}
	// The index the membership in force is known from: its Configuration entry while the
	// retained log holds it, else the base index.
	Index membership_index() const noexcept { return configs_.empty() ? base_index_ : configs_.rbegin()->first; }
	// A keepalive: contact and a grant, no log; one per heartbeat. A snapshot in progress sends it,
	// and with a lease a peer whose newest append left a heartbeat ago, its flight still out or this
	// leader persisting, hears one (read-lease.md, "The lease step").
	void lease_keepalive(NodeId id, Peer& peer, Actions& output) {
		if (!held_ || (!peer.snapshot && !peer.flights.empty() && now_ - peer.flights.back().sent < timing_.heartbeat)) { return; }
		keepalive(id, peer, output);
	}
	// A leased leader's Tick while it persists: keepalives once its heartbeat is due; nothing else of
	// drive runs (no entries, no CheckQuorum, no commit).
	void lease_heartbeat(Actions& output) {
		if (!held_ || !started_ || role_ != Role::Leader || install_ || now_ < heartbeat_deadline_) { return; }
		for (auto& [id, peer] : peers_) { lease_keepalive(id, peer, output); }
		heartbeat_deadline_ = deadline(timing_.heartbeat);
	}
	void keepalive(NodeId id, Peer& peer, Actions& output) {
		if (peer.keepalive && now_ - peer.keepalive->sent < timing_.heartbeat) { return; }
		const auto probe = needed_probe(id);
		auto rpc = token(); peer.keepalive = Flight{rpc, 0, 0, probe, now_, true, recording(), 0, durable_.commit_index};
		output.emplace_back(Send{id, AppendRequest{hard_.term, rpc, 0, 0, 0, probe, {}, 0, start_, grant(peer)}});
	}

	void replicate(NodeId id, Peer& peer, Actions& output, Token probe) {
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
	// D9: the least index every data voter of the membership in force has matched.
	Index data_matched() const {
		Index least = maximum;
		for (const auto& x : membership().members) {
			if (x.role != MemberRole::Voter) { continue; }
			if (x.incarnation == configuration_.local) { least = std::min(least, last_index()); continue; }
			auto found = peers_.find(x.incarnation);
			least = std::min(least, found == peers_.end() ? Index{0} : found->second.matched);
		}
		return least == maximum ? 0 : least;
	}
	void advance_commit(Actions& output) {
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
	void deliver(Actions& output) {
		if (busy() || delivered_through_ || reinstall_ || applied_ >= durable_.commit_index) { return; }
		std::vector<Entry> batch; std::size_t bytes = 0;
		for (Index index = applied_ + 1; index <= durable_.commit_index && batch.size() < limits_.rpc_entries; ++index) {
			const auto& entry = log_entry(index);
			if (!batch.empty() && (bytes > limits_.rpc_bytes || entry.payload.size() > limits_.rpc_bytes - bytes)) { break; }  // one historical entry may exceed the limit
			bytes += entry.payload.size(); batch.push_back(entry);
		}
		delivered_through_ = batch.back().index;
		output.emplace_back(Committed{applied_ + 1, std::move(batch)});
	}
	// A leader's read completes once confirmed and, if local, applied; a forwarded one is
	// answered once confirmed. A follower's completes once its leader's index is applied. None
	// needs storage, so a persist does not hold them (read-lease.md, "Reads while persisting").
	void ready_reads(Actions& output) {
		if (install_) { return; }
		if (role_ != Role::Leader) {
			std::erase_if(forwarded_, [&](const ForwardedRead& read) {
				if (!read.index || applied_ < read.index) { return false; }
				output.emplace_back(ReadReady{read.request, read.index}); return true;
			});
			return;
		}
		for (auto read = reads_.begin(); read != reads_.end();) {
			if (read->term != hard_.term || acknowledged(*read) < quorum()) { ++read; }
			else if (read->from) { output.emplace_back(Send{read->from, ReadIndexResponse{hard_.term, read->start, read->token, ReadIndexReply::Ready, read->index}}); read = reads_.erase(read); }
			else if (applied_ >= read->index) { output.emplace_back(ReadReady{read->request, read->index}); read = reads_.erase(read); }
			else { ++read; }
		}
	}

	FixedConfiguration configuration_;
	Membership base_membership_;           // in force at base_index
	std::map<Index, Membership> configs_;  // the Configuration entries in the retained log
	HardState hard_, durable_;
	detail::RetainedLog entries_;
	Index base_index_ = 0;
	Term base_term_ = 0;
	Limits limits_;
	RetainedStatePolicy retained_;
	Timing timing_;
	Flow flow_;
	std::uint32_t write_version_ = membership_version;  // the host's knob
	NodeId leader_ = 0;
	std::size_t log_bytes_ = 0;
	std::uint64_t now_ = 0, election_delay_, election_deadline_ = 0, heartbeat_deadline_ = 0;
	Token next_token_ = 0;
	Index applied_ = 0, delivered_through_ = 0;
	std::uint64_t epoch_ = 0;
	Role role_ = Role::Follower;  // beside the flags: one word holds them
	bool started_ = false, capture_mode_ = false, retiring_ = false;
	bool timed_out_ = false;  // acted on a TimeoutNow; campaigns once durable
	bool handed_off_ = false;  // a self-removing leader tried its transfer
	bool term_record_ = false;  // a reopen's first batch carries the hard state
	bool noop_deferred_ = false;  // a lazy leader: no entry of its term yet (lazy-noop.md)
	bool resting_ = false;  // quiescence: at rest, its timers stopped
	std::unique_ptr<FrozenCheckpoint> captured_;  // rare state off the idle object: a checkpoint's capture
	std::shared_ptr<CaptureOwner> capture_owner_ = std::make_shared<CaptureOwner>(CaptureOwner{this});
	std::optional<Pending> pending_;
	std::vector<Propose> staged_;  // proposals for the leader's next batch, in arrival order
	std::size_t staged_bytes_ = 0;
	std::unique_ptr<PendingInstall> install_;  // rare state off the idle object: an installation
	std::map<NodeId, Peer> peers_;
	std::set<NodeId> grants_;
	Term prevote_ = 0;  // the term a pre-vote in progress asks for, above 0; 0 for none
	std::set<NodeId> prevotes_;
	std::map<NodeId, std::uint64_t> answered_;  // a leader's last answer from each voter
	std::uint64_t leader_contact_ = 0;
	std::uint64_t acknowledge_at_ = maximum;  // a follower that left rest: its next re-acknowledgement
	std::vector<PendingRead> reads_;
	std::vector<ForwardedRead> forwarded_;  // a follower's reads at its leader
	Token start_ = 0;  // Start::nonce, naming this start in forwarded reads
	std::unique_ptr<Transfer> transfer_;  // a leader's transfer in progress (D6), off the idle object
	std::pair<NodeId, Token> acted_timeout_{};  // the last TimeoutNow this node acted on
	std::uint64_t leadership_start_ = 0;  // when this node last became leader
	std::uint64_t driven_ = 0;  // the clock of the last drive: with read leases a frame's time moves the clock past deadlines
	std::uint64_t timeout_after_ = 0;  // read leases: a TimeoutNow waits for this clock, E - d past the newest anchor granted with
	std::unique_ptr<FollowerLease> held_;  // read leases (lease_drift): a follower's ring and entries; null without
	std::uint64_t held_back_ = 0;  // appends sent empty: the peer's next entry is above its limits
	std::map<NodeId, Limits> peer_limits_;  // members' node limits, as the host reported them
	std::uint64_t membership_version_ = 1;  // bumped whenever a membership or a report changes
	mutable WireCap wire_;
	Index witness_bound_ = 0;  // a witness truncates only through this (D9)
	NodeId resume_ = 0;  // a reopen's leader at close, resumed at Start
	// A follower's install request (docs/mechanisms/install-request.md): asked of `leader` in
	// `term`, its frames correlated by `token`; `since` the wait began, `sent` the last frame;
	// `started` once the leader answered Started or InFlight.
	struct Reinstall { RequestId request; NodeId leader; Term term; Token token; std::uint64_t since, sent; bool started = false; };
	std::unique_ptr<Reinstall> reinstall_;  // rare state off the idle object
};

} // namespace kronuz::consensus

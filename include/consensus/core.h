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
	Core(FixedConfiguration configuration, RecoveredState recovered, Limits limits = {}, Timing timing = {}, Flow flow = {}, RetainedStatePolicy retained = {});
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
	void begin_retirement() noexcept;
	bool retirement_step(detail::RetirementBudget& budget) noexcept;
	bool retirement_drained() const noexcept;
	Index last_index() const noexcept { return base_index_ + static_cast<Index>(entries_.size()); }
	Index base_index() const noexcept { return base_index_; }
	LogBoundary base_boundary() const noexcept { return {base_index_, base_term_}; }
	std::optional<SnapshotKey> awaiting_snapshot(NodeId peer) const;
	bool snapshot_active(NodeId peer, const SnapshotKey& key) const;
	bool snapshot_sending(NodeId peer, const SnapshotKey& key) const;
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
	bool takes(std::size_t bytes) const noexcept;
	bool transferring() const noexcept { return transfer_ != nullptr; }
	// The incarnations a leader replicates to (every member, and removed ones until their
	// removal commits); empty otherwise.
	std::vector<NodeId> peers() const;
	// The limits the group applies to its next entry (R16).
	const Limits& group_limits() const { return limits_in_force(); }
	// The membership in force at the base index, as a snapshot carries it; absent for a
	// fixed group's founding membership.
	std::optional<Membership> base_membership() const { return retain_base_membership(base_membership_); }
	// The base membership a snapshot for `peer` carries: implicit only for a founding voter,
	// which knows the founding membership; explicit for anyone else, a joiner included (D5).
	std::optional<Membership> snapshot_membership(NodeId peer) const;
	std::optional<RetainedUsage> retained_suffix(LogBoundary boundary) const;
	std::optional<RetainedUsage> capture_usage(const LocalCheckpoint& request) const;
	std::optional<RetainedUsage> capture_usage(const InstallPrepared& request) const;
	Index witness_bound() const noexcept { return witness_bound_; }
	const HardState& durable_hard_state() const noexcept { return durable_; }
	const FixedConfiguration& configuration() const noexcept { return configuration_; }
	// The membership in force (the newest Configuration entry in the log, committed or not)
	// and the committed one: the newest at or below the durable commit index (Track C, D1).
	const Membership& membership() const noexcept { return configs_.empty() ? base_membership_ : configs_.rbegin()->second; }
	const Membership& committed_membership() const noexcept { return membership_at(durable_.commit_index); }
	// The membership in force at `index`: the newest Configuration entry at or below it.
	const Membership& membership_at(Index index) const;
	// Whether a ChangeMembership would pass D3's preconditions now: a leader, not busy or
	// transferring and not a witness, that committed an entry of its term, with no
	// configuration above its commit index.
	bool can_change_membership() const noexcept;
	// D3: the removal of a committed replacement's leaving member, which the leader's next
	// admitted Tick proposes; the Worker plans that Tick as this change (one configuration append).
	std::optional<Membership> removal() const;
	// A member's matched index, as the leader knows it (D8).
	std::optional<Index> progress(NodeId incarnation) const;

	// The leader this node knows of in its term; 0 for none.
	NodeId leader() const noexcept { return leader_; }
	// Read leases (docs/mechanisms/read-lease.md): the Core time (as Tick::now) until which this
	// member may answer from its state at `applied`; 0 for none, and always with lease_drift 0.
	std::uint64_t lease_until(Index applied) const;
	// Read leases: the part of a frame the lease reads, stepped when the host cannot hand the frame
	// over yet (the Worker waits: a persistence outstanding, its own storage): at a follower its
	// leader's append (contact, grant, an answer for what its durable log holds), at a leader an
	// answer (CheckQuorum, echo, anchor). A frame whose full step needs no storage (a pre-vote, a
	// read's index or its answer, in a term at or below this node's) is stepped whole. `done`:
	// nothing of the frame is left for its step (docs/mechanisms/read-lease.md, "The lease step").
	// The frame is not moved; stepping it again changes nothing.
	struct LeaseStep { Actions actions; bool done = false; };
	LeaseStep lease_step(const Receive& receive);
	// Read leases: a Tick that drives nothing, a busy Core's Tick and the one the Worker steps while it
	// owes the Core's next persistence to a checkpoint's capture: the clock, a leased leader's
	// keepalives once its heartbeat is due (lease_heartbeat), and forwarded reads' deadlines.
	Actions lease_tick(Tick tick);
	// The closed state, when this replica can close now: started, not fenced or retiring,
	// nothing persisting or out for application, applied at the commit index and a checkpoint
	// there (docs/mechanisms/quiescence.md). Rest is not required: closing an awake group is
	// safe, and its reopen may cost an election.
	std::optional<ClosedState> closed_state() const;
	// Before Start: resumes the closed term when `closed` matches the recovered state exactly
	// (hard state, last index and term, membership and its index); false, changing nothing,
	// for a stale one. The first storage batch then carries the hard state (the term record).
	bool reopen(const ClosedState& closed);
	// The log holds `boundary`: it is the base, or an entry the log retains with that term.
	bool retains_suffix(LogBoundary boundary) const;
	// The term of the entry at `index`, while the retained log or its base holds it.
	std::optional<Term> term_at(Index index) const;
	// The earliest Tick time (as Tick::now) at which a Tick changes Core's state beyond its clock
	// (docs/mechanisms/deadlines.md); `maximum` when none would: before Start, while a persistence
	// is outstanding (its Persisted is the next event; a leased leader's heartbeat and a forwarded
	// read's deadline still fall due), fenced, retiring, at rest, or a member that never campaigns. A host that
	// ticks by then delays nothing; an earlier Tick is harmless.
	// Retirement, a D3 removal and a witness's hand-off are due at once; a follower's deadlines and
	// a leader's heartbeat may be past; a leader's others count only while ahead of the clock.
	std::uint64_t next_deadline() const;

	class FrozenCheckpoint {
	public:
		const RecoveredState& metadata() const { validate(); return state_; }
		std::size_t size() const { validate(); return count_; }
		const Entry& entry(std::size_t offset) const;
		Token token() const noexcept { return token_; }
	private:
		friend class Core;
		FrozenCheckpoint(const Core& owner, Token token, RecoveredState state, std::size_t count);
		void validate() const;
		std::shared_ptr<CaptureOwner> owner_;
		Token token_;
		RecoveredState state_;
		std::size_t count_;
	};
	struct CapturedActions { Actions actions; std::optional<FrozenCheckpoint> capture; };
	// Trusted Worker path: the same transition retains a validated range rather
	// than materializing its entries into the legacy persistence action.
	CapturedActions step_capture(Event event);

	Actions step(Event event);
	// Quiescence (docs/mechanisms/quiescence.md): at rest, with no timer armed.
	bool resting() const noexcept { return resting_; }
	// The node (Member::node) of the leader this node knows of; 0 for none.
	NodeId leader_node() const;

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
	void pace(Peer& peer, const Flight& flight) const;
	bool is_voter(NodeId incarnation) const { return votes_in(membership(), incarnation); }
	std::vector<NodeId> voters() const;
	std::size_t quorum() const { return voter_count(membership()) / 2 + 1; }
	// The incarnations a leader replicates to: every member in force, and those of the
	// committed membership until their removal commits (D4).
	std::set<NodeId> replicas() const;
	// What a checkpoint or install records as its base membership: nothing for a fixed
	// configuration's founding membership, so a fixed group's bytes stay as they were.
	std::optional<Membership> retain_base_membership(std::optional<Membership> m) const;
	// A Configuration entry without limits keeps those before it (R16).
	void note_append(const Entry& entry);
	// The limits a group applies: its newest configuration's, else the node's (R16).
	const Limits& limits_of(const Membership& m) const { return m.limits ? *m.limits : limits_; }
	const Limits& limits_in_force() const { return limits_of(membership()); }
	// What a leader admits: the group's command and RPC limits, within its own node's and
	// every reported member's, so no member's transport or admission refuses a new command.
	Limits wire_limits() const;
	// What one peer's transport takes: its own node's limits and this node's, which encode
	// and admit the frame; no other member's, so a member reporting lower limits holds back
	// no other (M8). An entry above them, by command or RPC bytes, is held back; the peer
	// catches up by install once a checkpoint covers it (condition 22). The group's limits
	// are not among them: they apply by position, so an entry written before a lowering
	// stays sendable.
	Limits peer_wire_limits(NodeId peer) const;
	// A report that fails validation is ignored: a zero limit would empty every RPC.
	// Quiescence: what ends a rest. A leader's: a frame, a request, a report, or Wake; a
	// follower's: Wake (its leader's frames decide its rest; LeaderGone or its leader's Gone ends it).
	bool wakes(const Event& event) const;
	// Ends a rest: a leader heartbeats at once, rests again only once every replica acknowledges
	// that round, and starts CheckQuorum's window afresh; a follower's election timer runs from
	// now, and its re-acknowledgement is due at once (reacknowledge).
	void wake(Actions&);
	// A follower that leaves rest and keeps its leader, woken or on a frame that tells it nothing
	// new (a stale one), re-acknowledges its durable log to it every heartbeat interval, once
	// nothing persists, until a frame from it rests it again: a leader that still leads wakes or
	// stays awake on it and heartbeats it back to rest. `stale`: such a frame ended the rest.
	void reacknowledge(bool stale, std::pair<Term, NodeId> followed, Actions& output);
	// A leader at rest has nothing to send: every replica acknowledged its whole log and its
	// commit index, its term's entry is committed (a lazy leader holds none, lazy-noop.md), the
	// membership in force is committed and settled, and no read, transfer or snapshot is in progress.
	bool leader_at_rest() const;
	void handle(Wake, Actions&) {}  // step() woke it
	// The node-pair detector: a follower whose leader is on `node` drops it and elects within its
	// election timeout, as on a missed heartbeat.
	void handle(LeaderGone gone, Actions& output);
	// Read leases keep the vote guard: only a leader's frame, a Start or leaving leadership moves it.
	void leader_lost(Actions& output);
	void handle(PeerLimits report, Actions&);
	// Commands are bound by the command limit in force; a Configuration entry only by its
	// encoding (maximum_membership_bytes), so lowering the limit cannot wedge a group (R16).
	static bool fits(const Entry& entry, const Limits& limits);
	// What a recovered entry is checked against: the group's limits at its position, or the
	// ceilings where the group set none. A node's own limits govern what it admits from now
	// on, not what it already holds, so lowering them never stops it reopening.
	const Limits& recovered_limits(Index index) const;
	// The limits an entry at `index` is checked against: those in force just before it.
	const Limits& limits_at(Index index) const { return limits_of(membership_at(index - 1)); }
	void note_truncate(Index from) { configs_.erase(configs_.lower_bound(from), configs_.end()); ++membership_version_; }
	void note_base(Index through);
	// The newest probe `peer` has not answered: one answer confirms every read admitted before it.
	Token needed_probe(NodeId peer) const;
	// A read counts acknowledgements only from voters of the membership in force (D4).
	std::size_t acknowledged(const PendingRead& read) const;
	std::size_t log_offset(Index index) const;
	const Entry& log_entry(Index index) const { return entries_.at(log_offset(index)); }
	Term log_term(Index index) const { return index == base_index_ ? base_term_ : log_entry(index).term; }
	// A received entry holding an unknown RFTM version is a refused frame, like damaged bytes.
	bool valid_entry(const Entry& entry) const;
	std::uint64_t deadline(std::uint64_t delay) const { return delay > maximum - now_ ? maximum : now_ + delay; }
	void reset_election() { election_deadline_ = deadline(election_delay_); }
	Token token();
	void fence(std::string reason, Actions& output);
	void follower(NodeId leader, Actions& deferred);
	// A leader's read refused: a local one by Reject, a forwarded one by its answer.
	void refuse(const PendingRead& read, ReadIndexReply reason, Actions& output);
	// A leader's batch with no log mutation of its own carries the staged proposals (Flow::pipeline).
	void persist(StorageBatch batch, Actions deferred, Actions& output, bool elected = false);
	// Places the staged proposals at the log's end, in order, each checked as a lone proposal
	// would be; returns how many proposals the batch carries (a lazy leader's NoOp is not one).
	std::size_t take_staged(StorageBatch& batch, Actions& deferred, Actions& output);
	// Refuses the staged proposals, which no batch carries: the node no longer leads.
	void drop_staged(RejectReason reason, Actions& output);
	void handle(Start start, Actions& output);
	bool lone_voter() const;
	// Condition (1) (docs/mechanisms/lazy-noop.md): the lone voter whose durable commit is its last
	// index holds every committed entry, committed; and the NoOp fits beside a write in one batch.
	bool defers_noop(Index commit, Index last) const { return lone_voter() && commit == last && retained_.batch_entries >= 2; }
	// A Tick's clock: with read leases one earlier than a frame stepped since still counts, at the
	// Core's clock; false for a Tick to ignore.
	bool clock(const Tick& tick);
	void lease_tick(const Tick& tick, Actions& output) { if (clock(tick)) { lease_heartbeat(output); expire_reads(output); } }
	void handle(Tick tick, Actions& output);
	void handle(Persisted completion, Actions& output);
	void handle(StorageFault failure, Actions& output) { fence(std::move(failure.error), output); }
	std::optional<InstallRejectReason> install_rejection(const InstallPrepared& request) const;
	// The image a pending install request asked for: from its leader, in its term.
	bool asked_by(const InstallPrepared& request) const;
	void handle(InstallPrepared request, Actions& output);
	void handle(InstallActivated completion, Actions& output);
	void handle(InstallActivationFailed failure, Actions& output);
	void release_snapshots(SnapshotReleaseReason reason, Actions& output);
	void release_snapshot(NodeId id, Peer& peer, SnapshotReleaseReason reason, Actions& output, bool probe = false);
	void handle(SnapshotSourceReady ready, Actions& output);
	void handle(SnapshotTransferFailed failure, Actions& output);
	// Progress stamps the flight at this clock; it ends only snapshot_timeout without any.
	void handle(SnapshotProgress progress, Actions&);

	std::optional<RejectReason> checkpoint_rejection(const LocalCheckpoint& request) const;
	void handle(LocalCheckpoint request, Actions& output);
	void handle(Failed failure, Actions& output);
	void handle(Repair request, Actions& output);
	// A follower asks its leader for its image (docs/mechanisms/install-request.md).
	void handle(RequestInstall request, Actions& output);
	void drop_install(RejectReason reason, Actions& output);
	// A pending request's next frame or end: unanswered, it is resent each heartbeat and fails
	// NotLeader after an election timeout; answered, it is asked again after snapshot_timeout
	// with no image admitted.
	std::uint64_t install_deadline() const;
	void ask_install(Actions& output);
	void handle(Applied completion, Actions& output);
	void handle(ChangeMembership change, Actions& output);
	// Whether a Configuration entry of `bytes` fits the retained log now, its control reserve included.
	bool configuration_fits(std::size_t bytes) const;
	void propose_membership(RequestId request, const Membership& next, Actions& output);
	// D6: the target must be a voter, not a witness or learner, of the membership in force.
	void handle(TransferLeadership request, Actions& output);
	void start_transfer(NodeId target, Actions& output);
	// The most caught-up data voter of the membership in force among those that answered
	// since this node became leader and within the election timeout (D4, D9).
	std::optional<NodeId> handoff_target() const;
	bool witness_self() const;
	// Sends TimeoutNow once the target has matched the leader's last index.
	void timeout_now(Actions& output);
	// A proposal joins the staged batch (docs/DRIVER.md, Pipelined proposals): persisted at once
	// when nothing persists, else with the leader's next batch.
	void handle(Propose proposal, Actions& output);
	// Why a proposal of `bytes` is refused with `entries` and `bytes_before` placed ahead of it.
	std::optional<RejectReason> proposal_refusal(std::size_t bytes, std::size_t entries, std::size_t bytes_before) const;
	void handle(Read read, Actions& output);
	// A leader's read, local or forwarded: refused before an entry of its term commits (a lazy
	// leader's while an earlier-term entry sits above its commit) and at limits.reads; else
	// confirmed by a probe sent after its admission.
	void admit_read(PendingRead read, Actions& output);
	// The commit index answers a read: an entry of the leader's term is committed, or the leader
	// is lazy (condition (1) held at its election) and its commit is its last index.
	bool reads_at_commit() const;
	// Read leases (docs/mechanisms/read-lease.md). l_L = (E - d)(1 - rho) / (1 + rho), rounded
	// down, on the leader's clock: a quorum's vote guards hold E on theirs from after its anchor.
	std::uint64_t lease_length() const;
	// A leader records an append only while the commit index answers reads, and only with a
	// start nonce, which names its rpcs across a reopen.
	bool recording() const { return held_ && start_ && reads_at_commit(); }
	// s_q: the quorum-th newest anchor among the voters of the membership in force, the leader's
	// own clock among them while it is one; none while the commit index does not answer reads, a
	// transfer is in progress, or the lease is past.
	std::optional<LeaderLease> leader_lease() const;
	// The grant an append to `peer` carries: what is left of the leader's lease, echoing the
	// peer's newest answer. A TimeoutNow waits until E - d past the newest anchor granted with.
	LeaseGrant grant(const Peer& peer);
	// An answer in this term to an append of this start: the follower stepped it after its send,
	// so its guard holds from then; a recorded one anchors the leader's lease.
	void credit(Peer& peer, const Flight& flight);
	// The follower's lease state for its leader in its term, emptied when either changes.
	FollowerLease& follower_lease();
	// A grant from the current leader in its term adds (index, a + remaining - d), `a` this
	// follower's answer to the rpc it echoes: an answer the leader had before it granted.
	void take_grant(const AppendRequest& request);
	// Each first answer to an rpc of the current leader goes into the ring, with the time of its
	// step; true for it. A duplicate or reordered append, at or below the newest rpc answered of its
	// start, answers later than the answer its leader may have counted: it joins nothing.
	bool record_answer(const AppendRequest& request);
	// An answer that acknowledges only the durable log (a refusal acknowledges nothing) goes at once
	// when `now` takes it; one past it waits in `output` for the batch's persistence, and the rpc's
	// first answer also goes at once for the durable prefix. The durable log ends below the batch's
	// mutation: nothing else persists during a step.
	void respond(NodeId leader, const AppendRequest& request, AppendResponse response, const StorageBatch& batch, Actions& output, Actions* now);
	// The durable log's last index this log shares: below an outstanding mutation's first index.
	Index durable_last() const noexcept { return pending_ && pending_->log_from ? pending_->log_from - 1 : last_index(); }
	// Read leases: a follower's lease step of its leader's append in a durable term (read-lease.md,
	// "The lease step"): the contact and the grant, and the rpc's first answer capped at the durable
	// log. A refusal answers only an append without entries: an earlier one still waiting for its
	// step may extend the log it checks. True when its step would add nothing: below the base, the
	// refusal alone (the base only rises); else every entry present, no commit to learn, a witness's
	// truncation bound kept (only a witness reads it), and the answer whole.
	bool lease_append(NodeId source, const AppendRequest& request, Actions& output);
	// The host's request for the deferred NoOp (lazy-noop.md): placed like a proposal; Current
	// once the term has its entry.
	void handle(AppendNoOp request, Actions& output);
	// A follower's read goes to its leader (docs/mechanisms/follower-read.md); a host that
	// gave no start nonce keeps the follower's reads refused.
	void forward(const Read& read, Actions& output);
	// One deadline from the send to the apply: election_max (review V4).
	std::uint64_t forwarded_deadline() const;
	void expire_reads(Actions& output);
	void handle(Receive receive, Actions& output);
	void answer_prevote(NodeId source, const PreVoteRequest& request, Actions& output);
	// Read leases: frames whose full step needs no storage, so a lease step steps them whole: a
	// pre-vote (answered, never changing the term), a read's index request or its answer in a term
	// at or below this node's (one of a later term raises the term, which persists).
	bool storage_free(const Message& message) const;
	void step_storage_free(NodeId source, const Message& message, Actions& output);
	bool valid(const VoteRequest& request) const { return request.term > 0 && request.last_index < maximum && request.last_term <= request.term && ((request.last_index == 0) == (request.last_term == 0)); }
	bool valid(const PreVoteRequest& request) const { return valid(VoteRequest{request.term, request.last_index, request.last_term}); }
	bool valid(const PreVoteResponse& response) const { return response.request_term > 0; }
	bool valid(const TimeoutNow& request) const { return request.term > 0 && request.token > 0 && request.last_index < maximum; }
	bool valid(const Gone& gone) const { return gone.term > 0; }
	bool valid(const InstallRequest& request) const;
	bool valid(const ReadIndexRequest& request) const { return request.term > 0 && request.start > 0 && request.token > 0; }
	bool valid(const ReadIndexResponse& response) const;
	bool valid(const InstallRequestResponse& response) const;
	bool log_up_to_date(Index index, Term term) const;
	// A leader is a current leader too: it refuses pre-votes and ignores untransferred votes,
	// so a rejoining node cannot depose it (D7); CheckQuorum removes a leader cut off.
	// A follower at rest wakes on another member's (pre-)vote, and the wake holds its leader
	// current (wake()); its leader's own campaign does not wake it, so it is answered.
	// With read leases this is the vote guard (read-lease.md): election_min past the newest of a
	// current leader's frame, its Start and its leadership, known leader or not.
	bool heard_from_leader() const;
	bool valid(const VoteResponse&) const { return true; }
	bool valid(const SnapshotResponse& response) const { return valid_snapshot_response(response); }
	bool valid(const AppendResponse& response) const;
	bool valid(const AppendRequest& request) const;
	void receive_message(NodeId source, VoteRequest request, StorageBatch&, Actions& output);
	void receive_message(NodeId, PreVoteRequest, StorageBatch&, Actions&) {}  // answered in handle(Receive)
	// D6: act once per token, only as the sender's caught-up follower in its term, and only
	// as a voter (never a witness or learner); handle(Receive) campaigns after settling.
	void receive_message(NodeId source, TimeoutNow request, StorageBatch&, Actions&);
	void receive_message(NodeId, Gone, StorageBatch&, Actions&) {}  // handled in handle(Receive)
	// A leader ships at most one image per requester per leader base: `imaged` records the base
	// of the image the peer last installed or rejected, and a leader change drops it with the peer.
	void receive_message(NodeId source, InstallRequest request, StorageBatch&, Actions& output);
	void receive_message(NodeId source, InstallRequestResponse response, StorageBatch&, Actions& output);
	// A forwarded read is one more PendingRead; a resend of one pending is answered once.
	void receive_message(NodeId source, ReadIndexRequest request, StorageBatch&, Actions& output);
	// Only the answer to a pending read of this start counts: from the leader asked, in the
	// read's term, while that term and leader stand (review V1).
	void receive_message(NodeId source, ReadIndexResponse response, StorageBatch&, Actions& output);
	void receive_message(NodeId source, PreVoteResponse response, StorageBatch&, Actions& output);
	void receive_message(NodeId source, VoteResponse response, StorageBatch&, Actions& output);
	void receive_message(NodeId source, AppendRequest request, StorageBatch& batch, Actions& output) { receive_append(source, std::move(request), batch, output, nullptr); }
	// `now`: where an answer for what the durable log holds goes at once; null defers every answer.
	void receive_append(NodeId source, AppendRequest request, StorageBatch& batch, Actions& output, Actions* now);
	// Adds a log mutation to a step's batch: a later one starts within or right after the
	// entries already staged (the log in memory includes them), and replaces from there.
	static void stage(StorageBatch& batch, Index replace_from, std::vector<Entry> suffix);
	// A leader's answer in its term, the part the lease reads: CheckQuorum, the echo and the anchor
	// credit (read-lease.md, "The lease step"). True when nothing else of it is left for its step:
	// no such peer, a keepalive's, a flight's that matches nothing more (another probe, or
	// `matched != through`), or a superseded flight's failure. With a lease, also a superseded
	// success that acks no probe and nothing past `matched`: the told/woke marks it skips are
	// quiescence's, which a lease rules out.
	bool credit_answer(NodeId source, const AppendResponse& response);
	void receive_message(NodeId source, AppendResponse response, StorageBatch&, Actions& output) { receive_answer(source, response, output); }
	void receive_answer(NodeId source, const AppendResponse& response, Actions& output);
	// A success in this term: the follower holds this log through `matched`, so each flight
	// ending there is done; later ones stay in flight.
	void acknowledge(NodeId source, Peer& peer, Index matched, Actions& output);
	// A frame carrying `probe` left after every read whose probe is at or below it was admitted.
	void acknowledge_read(NodeId source, Token probe);
	void receive_message(NodeId source, SnapshotResponse response, StorageBatch&, Actions& output);

	// `tick`: an admitted Tick drives, whose admission funds a campaign or a due D3 removal.
	void drive(Actions& output, bool tick);
	void campaign(Actions& output, bool transfer = false);
	void become_leader(Actions& output);
	// The term's NoOp, in a batch of its own; false, appending nothing, with no room for it.
	bool append_noop(Actions deferred, Actions& output);
	// Leads this term from now: every replica from the next index, CheckQuorum's window afresh,
	// a heartbeat due at once.
	void lead();
	// The index the membership in force is known from: its Configuration entry while the
	// retained log holds it, else the base index.
	Index membership_index() const noexcept { return configs_.empty() ? base_index_ : configs_.rbegin()->first; }
	// A keepalive: contact and a grant, no log; one per heartbeat. A snapshot in progress sends it,
	// and with a lease a peer whose newest append left a heartbeat ago, its flight still out or this
	// leader persisting, hears one (read-lease.md, "The lease step").
	void lease_keepalive(NodeId id, Peer& peer, Actions& output);
	// A leased leader's Tick while it persists: keepalives once its heartbeat is due; nothing else of
	// drive runs (no entries, no CheckQuorum, no commit).
	void lease_heartbeat(Actions& output);
	void keepalive(NodeId id, Peer& peer, Actions& output);

	void replicate(NodeId id, Peer& peer, Actions& output, Token probe);
	// D9: the least index every data voter of the membership in force has matched.
	Index data_matched() const;
	void advance_commit(Actions& output);
	void deliver(Actions& output);
	// A leader's read completes once confirmed and, if local, applied; a forwarded one is
	// answered once confirmed. A follower's completes once its leader's index is applied. None
	// needs storage, so a persist does not hold them (read-lease.md, "Reads while persisting").
	void ready_reads(Actions& output);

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

// The member definitions, one header per mechanism (docs/dev/splits.md).
#include "core_lifecycle.h"
#include "core_drive.h"
#include "core_election.h"
#include "core_receive.h"
#include "core_replication.h"
#include "core_log.h"
#include "core_membership.h"
#include "core_snapshot.h"
#include "core_reads.h"
#include "core_lease.h"

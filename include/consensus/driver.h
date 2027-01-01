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

// The consensus Driver (docs/DRIVER.md): one per reactor loop, stepping each group placed on
// the loop only when it has work (an input, a completed IO, a due timer on the loop's wheel).
// Callers await task calls; what no caller awaits goes to the host's Sink. consensus::run is
// the blocking entry over the same Driver.

#pragma once

#include "worker.h"
#include "snapshot_channel.h"
#include "journal/blocking.h"

#include <atomic>
#include <concepts>
#include <deque>
#include <memory>
#include <optional>
#include <random>
#include <span>
#include <stdexcept>
#include <string>
#include <system_error>
#include <unordered_map>
#include <variant>
#include <vector>

namespace kronuz::consensus {

using GroupId = std::uint64_t;

struct Placement {
	Term term = 0;
	Index index = 0;
	bool operator==(const Placement&) const = default;
};

struct closed : std::runtime_error { closed() : std::runtime_error("consensus group closed") {} };
struct fenced : std::runtime_error { using std::runtime_error::runtime_error; };
// The fence reason of a recovered group whose store is above its control headroom: a whole
// reclaim pass left its pool short of the first turn, and nothing before Start frees more
// (docs/mechanisms/deadlines.md). The open fails with fenced(over_headroom).
inline constexpr const char* over_headroom = "storage above its control headroom at start";
// recover's gate refused the recovered log (docs/DRIVER.md, Recover gate): it retains none of the
// boundaries the host accepts. What the host needs to pick a remedy: the log's base, last index
// and membership, as recovered.
struct recover_refused : fenced {
	recover_refused(const std::string& reason, LogBoundary b, Index l, Membership m) : fenced(reason), base(b), last(l), membership(std::move(m)) {}
	LogBoundary base;
	Index last;
	Membership membership;
};
struct rejected : std::runtime_error {
	explicit rejected(RejectReason why) : std::runtime_error("consensus call rejected"), reason(why) {}
	RejectReason reason;
};
struct superseded : std::runtime_error { superseded() : std::runtime_error("another term's entry committed at the placement") {} };
struct compacted : std::runtime_error { compacted() : std::runtime_error("the placement is below the retained log") {} };
struct transfer_failed : std::runtime_error { transfer_failed() : std::runtime_error("leadership transfer failed") {} };
struct needs_peer : std::runtime_error { needs_peer() : std::runtime_error("the call needs another voting member") {} };
struct close_in_doubt : std::runtime_error { using std::runtime_error::runtime_error; };
// create_from_capture of a group the host holds (stored, closed or lost) or this Driver opened.
struct exists : std::logic_error { exists() : std::logic_error("the group exists") {} };
using stalled = kronuz::journal::stalled;

struct GroupOptions {
	FixedConfiguration configuration;
	std::optional<Membership> founding{};
	kronuz::journal::AdmissionLimits admission;
	Limits limits{};
	Timing timing{};
	WorkerLimits scheduling{};
	std::optional<SnapshotLimits> snapshots{};
	std::size_t inbox = 256;
};

struct Seams {
	task::scheduler_ref scheduler;
	kronuz::journal::completion_ref io;
	kronuz::journal::Host& host;
	std::uint32_t loop = 0;
	std::uint64_t seed = 0;
};

// The install notices (docs/DRIVER.md, Install). `image` is borrowed for the Sink call only.
struct SendTransfer { NodeId peer; std::string frame; };
struct ValidateImage { Token token; LogBoundary boundary; NodeId source; kronuz::journal::ArtifactReader& image; };
struct ActivateImage { Token token; LogBoundary boundary; kronuz::journal::ArtifactReader& image; };

template <class S>
concept sink = requires(S& s, GroupId g, kronuz::journal::ArtifactReader& image) {
	s(g, std::declval<Send>());
	s(g, std::declval<Committed>());
	s(g, std::declval<RoleChanged>());
	s(g, std::declval<SendTransfer>());
	s(g, ValidateImage{0, {}, 0, image});
	s(g, ActivateImage{0, {}, image});
	s(g, std::declval<CheckpointPublished>());
	s(g, std::declval<RepairCompleted>());
	s(g, std::declval<SnapshotNeeded>());
	s(g, std::declval<SnapshotTransmit>());
	s(g, std::declval<SnapshotReleased>());
	s(g, std::declval<Fenced>());
};

template <class C>
concept capture = requires(C& c, std::span<char> chunk) {
	{ c.metadata() } -> std::convertible_to<CaptureMetadata>;
	{ c.read(chunk) } -> std::convertible_to<std::size_t>;
};

namespace driver_detail {

enum class Kind : std::uint8_t { open, propose, committed, read, transfer, repair, reinstall, checkpoint, close };

// A caller suspended on a group, in the caller's frame (docs/DRIVER.md, "Waiters"). The loop
// links it and completes it; a token's callback, on any thread, claims it and hops to the loop,
// which unlinks it before the resume. Only the claim's winner posts the caller's resume.
struct Waiter {
	enum : int { linked = 0, completed = 1, cancelled = 2 };
	bool claim(int outcome) noexcept { int expected = linked; return state.compare_exchange_strong(expected, outcome, std::memory_order_acq_rel); }
	std::atomic<int> state{linked};
	std::coroutine_handle<> handle;
	task::scheduler_ref home;
	task::scheduler_ref owner_scheduler;  // the loop: where a cancel hops; set before the callback registers
	void* owner = nullptr;      // the Group while linked
	void (*hop_to)(void* owner, Waiter&) noexcept = nullptr;  // the Driver's cancel on the loop
	Waiter *prev = nullptr, *next = nullptr;
	Kind kind = Kind::open;
	bool admitted = false;      // given to the Worker
	RequestId request = 0;
	std::optional<Event> event;  // what admission submits
	Placement placement;        // propose's result; committed's target
	NodeId target = 0;          // transfer
	Term noop = 0;              // change: the term whose deferred NoOp admission asked for
	std::optional<Index> read_index;  // read: confirmed, waiting for the apply
	std::optional<RepairCompleted> repaired;
	std::optional<CheckpointPublished> published;
	std::exception_ptr error;
	// checkpoint: the capture, type-erased, and the chunk read ahead
	void* capture = nullptr;
	CaptureMetadata (*metadata)(void*) = nullptr;
	std::size_t (*read)(void*, std::span<char>) = nullptr;
	std::uint64_t cap = 0;
	std::optional<CheckpointId> checkpoint;
	std::vector<char> chunk, ahead;
	bool chunk_final = false, offered_final = false, chunk_loaded = false;
	bool leaving = false;       // a close that leave() made: the group's state is deleted after it
	bool deferred = false;      // a close whose table record waits for Host::commit_closes (Close::deferred)
};

}  // namespace driver_detail

template <class Sink>
class Driver;

template <class Sink, class T>
T run(Driver<Sink>& driver, task::blocking_scheduler& scheduler, task::task<T> work);

template <class Sink>
class Driver {
	using Waiter = driver_detail::Waiter;
	using Kind = driver_detail::Kind;

public:
	// `membership` is the latest (appended) configuration, which a new leader can still roll back;
	// `committed_membership` is the one in force at the commit index (docs/DRIVER.md).
	struct GroupState { Role role; Term term; NodeId leader; Index committed, applied, last; Membership membership, committed_membership; bool resting = false, receiving = false; };

	Driver(Seams seams, Sink& sink);
	Driver(const Driver&) = delete;
	Driver& operator=(const Driver&) = delete;
	~Driver();

	// The one long-lived frame (D1): steps ready groups, a bounded number per resume, then
	// yields. On `stop`, shuts the loop down (D8 step 1) and returns once no IO is in flight.
	task::task<void> run(task::cancel_token stop = {});

	// Plain calls, on the loop.
	void open(GroupId id, GroupOptions options);
	void receive(GroupId id, Receive message);
	void applied(GroupId id, Applied completion);
	void application_failed(GroupId id, Index through, std::string reason);
	// A received transfer frame (RFTXFR01) from the source incarnation the transport admitted.
	void transfer(GroupId id, NodeId source, std::string frame);
	void validated(GroupId id, Token token) { validation(id, token, true); }
	void validation_failed(GroupId id, Token token) { validation(id, token, false); }
	void activated(GroupId id, Token token);
	void activation_failed(GroupId id, Token token, std::string reason);
	void peer_limits(GroupId id, PeerLimits limits);
	// Quiescence (docs/mechanisms/quiescence.md): ends the group's rest, as a request or a frame
	// due for it would.
	void wake(GroupId id);
	// The host's write-version knob (docs/mechanisms/hello.md): the newest RFTM version every peer
	// reads, current by default. Every open group's Configuration entries, and those of groups
	// opened later, are written under it. Throws std::invalid_argument for a version this build
	// does not write.
	void write_version(std::uint32_t version);
	// The node-pair detector's report: `node` stopped answering. Every open group following a
	// leader on it drops that leader and elects within its election timeout.
	void leader_gone(NodeId node);
	// An open group's own count; an id not open (closed, never opened) reads the count of plain
	// calls dropped on every id not open.
	std::uint64_t dropped(GroupId id) const;
	// The index a witness may truncate its log through (D9, Core::witness_bound): what every data
	// voter has matched, as its current leader reports it; absent for a group not open.
	std::optional<Index> witness_bound(GroupId id) const;
	std::optional<GroupState> state(GroupId id) const;
	// The group's closed state, RFTCLOS1 (docs/mechanisms/quiescence.md), when it can close
	// now: started, no call or frame waiting, at a checkpoint covering applied
	// (Core::closed_state). The host keeps it beside the checkpoint and hands it to recover.
	std::optional<std::string> closed_state(GroupId id) const;
	// The groups whose wheel entry is armed: group timers, which the blocking entry never
	// counts as a reason to wait (D5 step 4).
	std::size_t armed_group_timers() const;
	// The groups that hold a waiter, in order: what a stalled blocking entry names.
	std::vector<std::uint64_t> waiting_groups() const;
	// The rows the Driver holds: each open, created or closing group, and none once closed.
	std::size_t groups() const noexcept { return groups_.size(); }
	// IO tasks and turn watches in flight: the only frames a group holds besides its callers'.
	std::size_t in_flight() const noexcept { return in_flight_; }
	task::scheduler_ref scheduler() const noexcept { return scheduler_; }
	kronuz::journal::TurnDriver& turns() noexcept { return turns_; }

	// Task calls.
	task::task<void> create(GroupId id, kronuz::journal::Identity identity, task::cancel_token token = {});
	// Founds the group from a capture (docs/DRIVER.md, Create from a capture): the capture is the
	// base checkpoint at (through, its term), and the hard state {term, no vote, commit through}.
	// Completes once that record is durable and the group started, as create does; a crash before
	// leaves the group absent. Refused before any IO: a group the host or this Driver holds
	// (`exists`), a term below the capture's (std::invalid_argument), a cancelled token. A cancel
	// or a capture's throw before the publication starts ends the founding, absent, the row fenced.
	template <capture Capture>
	task::task<void> create_from_capture(GroupId id, kronuz::journal::Identity identity, Capture source, Term term, task::cancel_token token = {});
	template <class Restore>
	task::task<void> recover(GroupId id, Restore restore, task::cancel_token token = {});
	// Recovers the group and reopens it with the closed state the host kept at close
	// (closed_state): a matching one resumes its term with no election, a stale one is unused.
	// Damaged bytes or another replica's fail the call with kronuz::journal::Corruption.
	template <class Restore>
	task::task<void> recover(GroupId id, Restore restore, std::optional<std::string> closed, task::cancel_token token = {});
	// Gated (docs/DRIVER.md, Recover gate): once the log is recovered and `closed` applied, and
	// before Start, a log that retains none of `accept` (Core::retains_suffix) fences the group and
	// the call fails with recover_refused; nothing that changes consensus state has run. An empty
	// `accept` is no gate.
	template <class Restore>
	task::task<void> recover(GroupId id, Restore restore, std::optional<std::string> closed, std::vector<LogBoundary> accept, task::cancel_token token = {});
	task::task<Placement> propose(GroupId id, std::string command, task::cancel_token token = {});
	task::task<void> committed(GroupId id, Placement placement, task::cancel_token token = {});
	// On a lazy leader the change follows the term's NoOp, which the Driver appends and waits to
	// commit, as an elected NoOp would have (docs/mechanisms/lazy-noop.md).
	task::task<Placement> change_membership(GroupId id, Membership next, task::cancel_token token = {});
	// A lazy leader's deferred NoOp, on the host's request (docs/mechanisms/lazy-noop.md): the
	// NoOp's placement. Fails with rejected{Current} once the term has its entry.
	task::task<Placement> append_noop(GroupId id, task::cancel_token token = {});
	task::task<void> transfer_leadership(GroupId id, NodeId target, task::cancel_token token = {});
	task::task<RepairCompleted> repair(GroupId id, LogBoundary boundary, task::cancel_token token = {});
	// Restores a follower whose application state is lost from its leader's image, where repair
	// cannot (docs/mechanisms/install-request.md): the leader ships its base once through the
	// snapshot channel, and the call completes as repair's does, at the image's boundary with the
	// epoch advanced, the committed entries after it delivered from this replica's own log.
	// Fails with rejected{reason}: Current, the leader ships at most one image per requester per
	// leader base, so it refuses when it holds no image, its base is below this replica's, or it
	// already shipped this replica one at that base; it keeps one entry per member, dropped at a
	// leader change (repair from this replica's own base, or ask again once the leader checkpoints
	// past it); NotLeader, no leader known, the one asked does not lead, or leadership changed
	// before the image was admitted; Busy, an install, persistence, delivered range or another
	// request in progress; LeaderMustTransfer, this replica leads; InvalidRepair, a witness, which
	// holds no state, or a removed incarnation (the leader answers NotMember).
	task::task<RepairCompleted> reinstall(GroupId id, task::cancel_token token = {});
	template <capture Capture>
	task::task<CheckpointPublished> checkpoint(GroupId id, std::uint64_t application_cap, Capture source, task::cancel_token token = {});
	task::task<ReadReady> read(GroupId id, task::cancel_token token = {});
	// A group that closes into the host's table commits its record when the close completes
	// (Close::now) or stages it for Host::commit_closes (Close::deferred); a released one has none.
	// Closes joined on a group take Close::now if any of them asks for it before its Store closes.
	task::task<void> close(GroupId id, Close mode = Close::now) { return closing(id, false, mode); }
	// Closes the group as close() does, then deletes what the host keeps of it, closed or released
	// (Host::delete_group), so a later create starts it empty (docs/DRIVER.md, Leave and rejoin).
	task::task<void> leave(GroupId id) { return closing(id, true, Close::now); }

private:
	template <class S, class T> friend T consensus::run(Driver<S>&, task::blocking_scheduler&, task::task<T>);
	enum class Holder : std::uint8_t { none, reactor, entry };

	// close and leave. A leave of an id not open gets a row with no Worker, which only deletes.
	task::task<void> closing(GroupId id, bool leaving, Close mode);

	// A group's install state, from its first transfer to its close (docs/DRIVER.md, Install).
	struct Install {
		Install(Worker& worker, const Timing& timing) : channel(worker, timing.snapshot_timeout, timing.rpc_timeout) {}
		SnapshotChannel channel;
		std::deque<std::pair<NodeId, std::string>> frames;  // received, not yet taken by the channel
		std::uint64_t active = 0;  // when the channel last took a frame, in scheduler ns
		Token validating = 0;                               // the ValidateImage the Sink holds
		std::optional<std::pair<Token, bool>> answer;       // validated or validation_failed
	};

	struct Group : wheel::timer_entry {
		Driver* driver = nullptr;
		GroupId id = 0;
		std::unique_ptr<Worker> worker;
		// Rare state lives off the idle entry (Y9): create's founding roles, the install announced to the Sink.
		std::unique_ptr<Membership> founding;
		Timing timing{};
		Waiter *head = nullptr, *tail = nullptr;
		std::vector<Receive> inbox;
		std::size_t inbox_limit = 256;
		std::optional<Applied> applied;
		std::optional<std::pair<Index, std::string>> application_failure;
		std::optional<std::pair<Token, std::optional<std::string>>> activation;
		std::unique_ptr<SnapshotActivation> activating;
		std::unique_ptr<Install> install;
		std::vector<Event> notices;  // PeerLimits, Wake and LeaderGone, in order
		std::string fence_reason;
		Group* ready_next = nullptr;
		std::uint64_t dropped = 0;
		unsigned io = 0;  // IO tasks and turn watches in flight
		bool queued = false, opened = false, started = false, closing = false, retiring = false, closed = false, watching = false, fence_seen = false, pressured = false;
		bool witnessed = false;  // acknowledged a range as a witness's own: acknowledges every later one
	};

	// A call's frame state: its waiter, its token's callback, and the hops between the caller's
	// scheduler and the loop.
	struct Call {
		Call(Driver& d, Kind kind, task::cancel_token t) : driver(d), token(std::move(t)) { waiter.kind = kind; waiter.home = task::current(); }
		Call(const Call&) = delete;
		Call& operator=(const Call&) = delete;
		~Call();
		// To the loop, unless already there.
		struct Enter {
			Call& call;
			bool await_ready() const noexcept { return task::current() == call.driver.scheduler_; }
			void await_suspend(std::coroutine_handle<> h) const { call.driver.scheduler_.post(h); }
			void await_resume() const;
		};
		Enter enter() { return {*this}; }
		// Back to the caller's scheduler, for a call that ends before it links.
		struct Leave {
			Call& call;
			bool await_ready() const noexcept { return call.waiter.home == call.driver.scheduler_; }
			void await_suspend(std::coroutine_handle<> h) const { call.waiter.home.post(h); }
			void await_resume() const noexcept {}
		};
		Leave leave() { return {*this}; }
		// On the loop: finds the group and links the waiter; false (and the waiter already
		// failed) when the call ends here.
		bool begin(GroupId id, bool needs_peer_check);
		// create/recover on a group already opened (X15): waits for it to be ready, or ends now.
		bool resume_open();
		bool fail(std::exception_ptr error);
		void link(Group& g) { group = &g; driver.link(g, waiter); driver.mark_ready(g); }

		bool await_ready() const noexcept { return false; }
		bool await_suspend(std::coroutine_handle<> h);
		void await_resume();

		struct Cancel {
			Waiter* waiter;
			void operator()() const noexcept;
			static task::scheduler_ref driver_of(Waiter* w) noexcept { return w->owner_scheduler; }
			static void hop(void* raw);
		};

		Driver& driver;
		task::cancel_token token;
		Waiter waiter;
		Group* group = nullptr;
		bool failed = false;
		std::optional<task::cancel_callback<Cancel>> callback;
	};

	// The run frame's wait for a ready group, with the same claim protocol.
	struct Idle {
		Driver& driver;
		task::cancel_token stop;
		Waiter waiter;
		std::optional<task::cancel_callback<typename Call::Cancel>> callback;
		Idle(Driver& d, task::cancel_token s) : driver(d), stop(std::move(s)) { waiter.home = d.scheduler_; waiter.owner_scheduler = d.scheduler_; }
		~Idle();
		bool await_ready() const noexcept { return driver.ready_head_ || stop.requested(); }
		void await_suspend(std::coroutine_handle<> h);
		void await_resume() const noexcept {}
	};

	// A throw that ends the loop (one step() does not catch, as a power cut's) ends it for its
	// callers as a stop does: each completes with task::cancelled, none is left suspended.
	task::task<void> loop(task::cancel_token stop);

	void on_loop() const;
	std::unique_ptr<Group> row(GroupId id);
	Group* live(GroupId id);
	void count_drop(GroupId id);
	RequestId next_request() noexcept { return ++requests_; }
	std::string fence_reason(const Group& g) const { return g.fence_reason.empty() ? "consensus group fenced" : g.fence_reason; }
	// The Sink hears a fence once, and the group's other members hear Gone in its term: a
	// follower of this replica elects within its timeout, as on LeaderGone, though the node
	// stays up (docs/mechanisms/quiescence.md).
	void report_fence(Group& g);
	// D5: a voting member (voter or witness) other than this node.
	bool has_peer(const Group& g) const;

	// This node's role in the membership in force at `index`; none when it is not a member.
	std::optional<MemberRole> role_at(const Group& g, Index index) const;
	// Whether a Committed range is a witness's own (D9): this node is a witness at the range's last
	// index (committed, so no term truncates it), or was one at the apply index and has left since.
	// A witness incarnation never applies again, so every range after its first is its own too.
	bool witness_range(Group& g, const Committed& range);

	void link(Group& g, Waiter& w) noexcept;
	void unlink(Group& g, Waiter& w) noexcept;
	// Completion, on the loop: unlinks, then claims; the winner posts the caller's resume.
	void complete(Group& g, Waiter& w, std::exception_ptr error = {}) noexcept;
	// A cancel's hop, on the loop, while the waiter is still linked.
	static void cancelled_on_loop(void* owner, Waiter& w) noexcept;

	void mark_ready(Group& g) noexcept;
	static void fired(wheel::timer_entry& entry, bool expired) noexcept;
	void disarm(Group& g) noexcept { if (g.armed()) { scheduler_.cancel(g); } }

	// The ticks Core sees: milliseconds on the loop's clock, and a fresh election jitter.
	Tick tick(const Group& g);

	void pump();
	// What binds a closed state to this replica: its configuration's identities and member
	// incarnation, and the host table's incarnation of the group.
	ClosedIdentity closed_identity(GroupId id, const Worker& w) const;
	// recover's gate: the recovered log retains none of `accept` (none is no gate). The refusal
	// fences the Worker, so the row only closes and its close writes no record; the call carries
	// it, so the Sink hears no Fenced and the peers no Gone.
	std::exception_ptr refuse(Group& g, const std::vector<LogBoundary>& accept);
	// create's or recover's failure. The host's hold refuses a group a failed close left in
	// doubt with EIO before any IO, holding nothing; an EIO from later IO leaves the hold held.
	std::exception_ptr opening_error(GroupId id);
	// A closed group's node goes once nothing refers to it: close_step disarmed it, and it has
	// no waiter or IO; only the ready list can still link it. Its Worker is gone, so its hold
	// on the group ended: settle() releases what the host still keeps of it.
	void erase(Group& g);

	// One group's step: delivers its inputs and admits its calls, runs the Worker until it
	// reports no progress (a bounded number of turns, then the group is queued again), hands
	// any IO to the completion seam, dispatches actions, resolves waiters, and re-arms its
	// wheel entry at Core's next deadline.
	void step(Group& g);

	// The Worker's actions to their waiters or the Sink, and its IO to the completion seam.
	bool drain(Group& g);

	// The group's next wake on the wheel: Core's deadline, or a short retry while inputs or
	// calls wait for an admission nothing in flight will free. A turn refused with Pressure
	// leaves Core's clock and deadline behind: a deadline behind the clock retries in retry_ns.
	void arm(Group& g);
	// Start::nonce, from the system's entropy rather than the seeded stream: a host restarted
	// with the same seed still names a new start (docs/mechanisms/follower-read.md).
	static Token start_nonce();
	bool unadmitted(const Group& g) const;

	// The plain calls' inputs, in arrival order of kind; true if any reached the Worker.
	bool deliver(Group& g);

	// Submits what waits for admission: received messages first, then calls in order. Stops
	// at the first the Worker refuses for now.
	bool admit(Group& g);

	// checkpoint: reserves, attaches the capture's metadata, and starts reading its chunks.
	bool reserve(Group& g, Waiter& x);
	// Offers the next chunk: it reads one ahead to know which is final.
	bool offer(Group& g, Waiter& x);
	// create_from_capture: offers the capture's chunks once the founding checkpoint is reserved.
	bool feed(Group& g, Waiter& x);
	// Ends a founding before its publication: the row fences quietly, as recover's gate does (the
	// call carries the error; the Sink hears no Fenced), and only closes.
	void abandon_capture(Group& g, std::string reason);

	Waiter* find(Group& g, RequestId request);

	void dispatch(Group& g, Actions actions);

	// Resolves the waiters the group's state now decides, and moves a closing group on.
	void settle(Group& g);

	void fail_all(Group& g, std::exception_ptr error);

	// D8, close: refuses new calls and resolves with `closed` every waiter that holds no staged
	// record; the rest drain as they complete.
	void begin_close(Group& g);
	bool holds_record(Group& g, Waiter& x);
	void close_step(Group& g);
	// The close's end, its Worker gone. leave's delete runs here, before anything can reopen the
	// id; refused while the group's records wait for a turn, it runs again once that turn completes.
	void finish_close(Group& g);
	// leave's delete, on the group's loop with no Store of this Driver holding it: a closed or
	// released group goes; one the host does not hold (never held, or deleted) needs nothing.
	std::exception_ptr remove(GroupId id) noexcept;
	// A failed delete, by what the host keeps after it: a group in doubt (a failed commit, any
	// errno) or on a failed loop (EIO) is close_in_doubt; a group gone passes the error through.
	std::exception_ptr removal_error(GroupId id, std::exception_ptr error) const noexcept;
	// delete_group's EWOULDBLOCK while the group's records are staged or in flight: a turn ends it.
	// A hold, by a Store outside this Driver, does not: the leave fails with it.
	bool settling(GroupId id, const std::exception_ptr& error) const;

	Install& installing(Group& g);
	void validation(GroupId id, Token token, bool valid);
	// A transfer session's identity: an incarnation's, the same at both ends of the pair.
	static Identity session_identity(NodeId incarnation);
	TrustedSession session(const Group& g, NodeId peer) const;
	// Opens the peer's session on the channel; false when the channel refuses it.
	bool open_session(Install& in, const TrustedSession& session);
	// The group's transfers: the Sink's validation answer, received frames into the channel, its
	// step, its frames out to the Sink, and the image's validation (docs/DRIVER.md, Install).
	bool install_step(Group& g);

	// IO the machine issued for itself runs under the loop's shutdown token only (D8).
	void launch(Group& g, std::shared_ptr<kronuz::journal::IOOperation> operation);
	// A shared append or publication completes at its turn's barrier: wait for the group's
	// next record to be durable there. Shutdown cancels the watch and step never starts
	// another, so the loop neither spins on it nor waits for a turn no one may write (D8).
	// A group reopened from the host's table numbers its records past what its closed
	// incarnation retired, which the log no longer counts.
	void watch(Group& g);

	// After a blocking entry's own stop: the Driver takes calls again.
	void rearm() { stopping_ = false; shutdown_ = task::cancel_source{}; }

	// D8 step 1: every waiter completes with task::cancelled (cancel_reason::shutdown); new
	// calls complete the same way; staged records are still written.
	void shutdown();

	static constexpr unsigned group_budget = 64, turn_budget = 16;
	static constexpr std::size_t chunk_bytes = 65536;
	static constexpr std::uint64_t never = wheel::timer_wheel::never, max_ms = (never - 1) / 1'000'000, retry_ns = 1'000'000;

	task::scheduler_ref scheduler_;
	kronuz::journal::completion_ref io_;
	kronuz::journal::Host& host_;
	kronuz::journal::TurnDriver& turns_;
	std::uint32_t loop_;
	Sink& sink_;
	std::mt19937_64 random_;
	std::unordered_map<GroupId, std::unique_ptr<Group>> groups_;
	Group *ready_head_ = nullptr, *ready_tail_ = nullptr;
	Waiter* sleeper_ = nullptr;
	task::cancel_source shutdown_;
	RequestId requests_ = 0;
	std::uint64_t dropped_unknown_ = 0;
	std::uint32_t write_version_ = membership_version;
	std::size_t in_flight_ = 0;
	Holder holder_ = Holder::none;
	bool stopping_ = false;
};

// The blocking entry (D5, docs/DRIVER.md): runs `work` and the Driver's loop on the calling
// thread over `scheduler`, holding the loop's turn driver, committing each staged turn inline.
template <class Sink, class T>
T run(Driver<Sink>& driver, task::blocking_scheduler& scheduler, task::task<T> work) {
	namespace jd = kronuz::journal::detail;
	if (!(driver.scheduler() == task::scheduler_ref::of(scheduler))) { throw std::logic_error("the Driver runs on another scheduler"); }
	if (driver.holder_ != Driver<Sink>::Holder::none) { throw std::logic_error("the Driver is already running"); }
	auto& turns = driver.turns();
	kronuz::journal::TurnDriver::Hold hold(turns, kronuz::journal::TurnDriver::Holder::entry, task::scheduler_ref::of(scheduler));
	driver.holder_ = Driver<Sink>::Holder::entry;
	struct Release { Driver<Sink>& d; ~Release() { d.holder_ = Driver<Sink>::Holder::none; } } release{driver};
	task::cancel_source stop;
	jd::EntryResult<void> loop_result;
	auto loop_root = jd::entry_root(driver.loop(stop.token()), loop_result);
	jd::EntryResult<T> result;
	auto root = jd::entry_root(std::move(work), result);
	struct Destroy { std::coroutine_handle<> handle; ~Destroy() { handle.destroy(); } } destroy_loop{loop_root.handle}, destroy{root.handle};
	auto ref = task::scheduler_ref::of(scheduler);
	ref.post(loop_root.handle);
	ref.post(root.handle);
	std::exception_ptr turn_error;
	// Waits only toward an operation deadline: group timers never count (step 4).
	auto may_wait = [&] { return scheduler.armed_timers() > driver.armed_group_timers(); };
	for (;;) {
		const bool settled = scheduler.drive([&] { return result.finished || !turns.idle(); }, may_wait);
		if (!turns.idle()) {
			try { turns.commit(); } catch (...) { if (!turn_error) { turn_error = std::current_exception(); } }
			continue;
		}
		if (result.finished) { break; }
		if (!settled) { throw stalled(driver.waiting_groups()); }
	}
	// The work is done and nothing is staged: the Driver's loop stops once its IO lands.
	stop.request(task::cancel_reason::shutdown);
	for (;;) {
		scheduler.drive([&] { return loop_result.finished || !turns.idle(); }, [] { return false; });
		if (!turns.idle()) {
			try { turns.commit(); } catch (...) { if (!turn_error) { turn_error = std::current_exception(); } }
			continue;
		}
		break;
	}
	// A throw that ended the loop is the entry's: the Driver stays stopped.
	if (loop_result.error) { std::rethrow_exception(loop_result.error); }
	driver.rearm();  // the entry's stop ends this run only: the next entry starts afresh
	if (result.error) { std::rethrow_exception(result.error); }
	if (turn_error) { std::rethrow_exception(turn_error); }
	if constexpr (!std::is_void_v<T>) { return std::move(*result.value); }
}

}  // namespace kronuz::consensus

// The member definitions, one header per mechanism (docs/dev/splits.md).
#include "driver_calls.h"
#include "driver_waiters.h"
#include "driver_loop.h"
#include "driver_install.h"
#include "driver_close.h"

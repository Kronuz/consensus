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

// The consensus Driver (docs/DRIVER.md) on one loop: a lone voter's calls through Driver on
// inline_scheduler (no real time; the manual clock moves only when a case says so), each
// call's completion and cancellation row (async-drivers D8), close, and the blocking entry
// (D5), whose cross-thread wake case runs under TSan. `driver_test [case]`; no case runs them all.
#include "consensus/driver.h"
#include "faultlab/faultfs.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <functional>
#include <iostream>
#include <map>
#include <set>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

using namespace kronuz::consensus;
namespace j = kronuz::journal;
namespace fl = kronuz::faultlab;

namespace {

int checks = 0, failures = 0;
void check(bool value, const std::string& what) {
	++checks;
	if (!value) { ++failures; if (failures < 40) { std::cerr << "FAIL: " << what << '\n'; } }
}
template <class F> bool throws_as(F&& f, const std::function<bool(std::exception_ptr)>& match) {
	try { f(); } catch (...) { return match(std::current_exception()); }
	return false;
}

// The host's directory on `disk`, made on first use.
std::shared_ptr<j::IO> host_io(fl::filesystem& disk) {
	const auto names = disk.list();
	if (std::find(names.begin(), names.end(), "host") == names.end()) { disk.make_directory("host"); }
	return std::make_shared<fl::io>(disk, "host");
}

constexpr Timing compact{20, 40, 100, 200, 60000};
const j::TurnLogOptions turn_options{16 * 1024, 1024, 1, 4, 4096};
const j::AdmissionLimits admission{{256u << 20, 8192}, {256 * 1024, 3}, {64u << 20, 4}, 32, 3};
const j::Identity host_identity{'H', 'O', 'S', 'T'};

Limits limits() { Limits l; l.command_bytes = 1024; l.rpc_bytes = 4096; l.log_bytes = 64 * 1024; l.log_entries = 64; l.control_entries = 4; l.rpc_entries = 8; return l; }
GroupOptions options(std::vector<NodeId> voters, NodeId local = 1, std::optional<Membership> founding = {}) {
	GroupOptions o;
	o.configuration.local = local; o.configuration.voters = std::move(voters);
	o.configuration.cluster[0] = 'C'; o.configuration.configuration[0] = 'G';
	o.founding = std::move(founding);
	o.admission = admission; o.limits = limits(); o.timing = compact; o.scheduling = WorkerLimits{16, 128};
	return o;
}

// What the Driver hands the host, kept for the checks.
struct Sink {
	std::vector<std::pair<GroupId, Send>> sent;
	std::vector<std::pair<GroupId, Committed>> committed;
	std::vector<std::pair<GroupId, RoleChanged>> roles;
	std::vector<std::pair<GroupId, LogBoundary>> activations;
	std::vector<std::pair<GroupId, CheckpointPublished>> published;
	std::vector<std::pair<GroupId, RepairCompleted>> repaired;
	std::vector<std::pair<GroupId, Fenced>> fenced;
	std::size_t snapshots = 0;
	bool throw_committed = false;  // the application's handler fails
	void operator()(GroupId g, Send n) { sent.emplace_back(g, std::move(n)); }
	void operator()(GroupId g, Committed n) {
		if (throw_committed) { throw std::runtime_error("the application's handler failed"); }
		committed.emplace_back(g, std::move(n));
	}
	void operator()(GroupId g, RoleChanged n) { roles.emplace_back(g, n); }
	void operator()(GroupId, SendTransfer) {}
	void operator()(GroupId, ValidateImage) {}
	void operator()(GroupId g, ActivateImage n) { activations.emplace_back(g, n.boundary); }
	void operator()(GroupId g, CheckpointPublished n) { published.emplace_back(g, n); }
	void operator()(GroupId g, RepairCompleted n) { repaired.emplace_back(g, n); }
	void operator()(GroupId g, Fenced n) { fenced.emplace_back(g, std::move(n)); }
	void operator()(GroupId, SnapshotNeeded) { ++snapshots; }
	void operator()(GroupId, SnapshotTransmit) { ++snapshots; }
	void operator()(GroupId, SnapshotReleased) { ++snapshots; }
	// The application: applies each committed range at once (the test calls applied()).
	Index last_committed(GroupId g) const {
		Index last = 0;
		for (const auto& [id, c] : committed) { if (id == g && !c.entries.empty()) { last = std::max(last, c.entries.back().index); } }
		return last;
	}
};
static_assert(sink<Sink>);

// One host and one loop on an inline_scheduler: the turn driver's run() and the Driver's
// run() as roots. Turns and the Worker's own IO go through InlineCompletion, or through a
// HeldCompletion the case completes by hand.
struct Loop {
	fl::filesystem& disk;
	task::inline_scheduler scheduler;
	j::InlineCompletion inline_io;
	j::HeldCompletion held;
	std::unique_ptr<j::Host> host;
	Sink sink;
	std::unique_ptr<Driver<Sink>> driver;
	task::cancel_source stop;
	bool turns_done = false, driver_done = false;
	explicit Loop(fl::filesystem& d, bool hold_turns = false, bool hold_io = false, std::uint64_t seed = 7, j::TurnLogOptions log_options = turn_options) : disk(d) {
		host = std::make_unique<j::Host>(host_io(disk), host_identity, j::HostOptions{1, log_options});
		auto io = hold_io ? j::completion_ref::of(held) : j::completion_ref::of(inline_io);
		auto turns = hold_turns ? j::completion_ref::of(held) : j::completion_ref::of(inline_io);
		driver = std::make_unique<Driver<Sink>>(Seams{task::scheduler_ref::of(scheduler), io, *host, 0, seed}, sink);
		auto ref = task::scheduler_ref::of(scheduler);
		task::spawn(ref, host->driver(0).run(turns, stop.token()), [this](std::exception_ptr) { turns_done = true; });
		task::spawn(ref, driver->run(stop.token()), [this](std::exception_ptr) { driver_done = true; });
		run();
	}
	~Loop() { finish(); }
	// Runs what is queued, failing (not hanging) if the loop never settles.
	void run() {
		std::size_t budget = 1'000'000;
		scheduler.run_until([&] { return --budget == 0; });
		if (!budget) {
			auto s = driver ? driver->state(current) : std::nullopt;
			check(false, "the loop spins: role " + std::to_string(s ? int(s->role) : -1) + " committed " + std::to_string(s ? s->committed : 0) + " held " + std::to_string(held.held()));
			std::exit(1);
		}
	}
	GroupId current = 0;
	void finish() {
		if (!driver) { return; }
		stop.request(task::cancel_reason::shutdown);
		release();
		check(turns_done && driver_done, "the turn driver's and the Driver's runs end at shutdown");
		driver.reset(); host.reset();
	}
	// Completes every held primitive, and what they lead to.
	void release() {
		run();
		for (int n = 0; held.held(); ++n) {
			if (n == 100000) { check(false, "held IO never runs out"); std::exit(1); }
			held.complete(held.tickets().front()); run();
		}
	}
	// Starts `work` and runs the loop with no clock advance.
	template <class T> struct Started {
		bool done = false;
		std::exception_ptr error;
		std::optional<T> value;
	};
	template <class T> std::shared_ptr<Started<T>> start(task::task<T> work) {
		auto state = std::make_shared<Started<T>>();
		task::spawn(task::scheduler_ref::of(scheduler), std::move(work), [state](std::exception_ptr e, std::optional<T> v) { state->done = true; state->error = e; state->value = std::move(v); });
		run();
		return state;
	}
	std::shared_ptr<Started<bool>> start(task::task<void> work) {
		auto state = std::make_shared<Started<bool>>();
		auto wrapped = [](task::task<void> inner) -> task::task<bool> { co_await std::move(inner); co_return true; };
		task::spawn(task::scheduler_ref::of(scheduler), wrapped(std::move(work)), [state](std::exception_ptr e, std::optional<bool> v) { state->done = true; state->error = e; state->value = v; });
		run();
		return state;
	}
	template <class T> bool settle(task::task<T> work, std::optional<T>& out, std::exception_ptr& error) {
		auto state = start(std::move(work));
		release();
		out = state->value; error = state->error;
		return state->done;
	}
	bool settle(task::task<void> work, std::exception_ptr& error) {
		auto state = start(std::move(work));
		release();
		error = state->error;
		return state->done;
	}
	// The application: applies each Committed range as Core delivers it, one range at a time.
	void apply(GroupId g) {
		for (Index done = 0;;) {
			auto last = sink.last_committed(g);
			if (last <= done) { return; }
			driver->applied(g, Applied{last}); done = last;
			release();
		}
	}
	// A lone voter, created and leading.
	void lone(GroupId g) {
		current = g;
		driver->open(g, options({1}));
		std::exception_ptr error;
		check(settle(driver->create(g, j::Identity{'L', static_cast<char>(g)}), error) && !error, "create");
		apply(g);
	}
};

std::string what(std::exception_ptr error) {
	if (!error) { return "no error"; }
	try { std::rethrow_exception(error); } catch (const std::exception& e) { return e.what(); } catch (...) {}
	return "unknown";
}
template <class E> bool is(std::exception_ptr error) {
	if (!error) { return false; }
	try { std::rethrow_exception(error); } catch (const E&) { return true; } catch (...) {}
	return false;
}
bool committed_command(const Sink& sink, GroupId g, const std::string& command) {
	for (const auto& [id, c] : sink.committed) {
		if (id != g) { continue; }
		for (const auto& e : c.entries) { if (e.kind == EntryKind::Command && e.payload == command) { return true; } }
	}
	return false;
}

// A lone voter's first proposal succeeds with no clock advance, after create and after
// recover (X5, R9).
void lone_voter() {
	fl::filesystem disk;
	constexpr GroupId g = 11;
	Placement first;
	{
		Loop loop(disk);
		loop.driver->open(g, options({1}));
		std::exception_ptr error;
		check(loop.settle(loop.driver->create(g, j::Identity{'L', 'V'}), error) && !error, "create completes with no clock advance");
		const auto start = loop.scheduler.now();
		std::optional<Placement> placed;
		check(loop.settle(loop.driver->propose(g, "first"), placed, error) && !error && placed, "a lone voter's first proposal after create is placed with no clock advance");
		check(loop.scheduler.now() == start, "no clock advance");
		if (placed) { first = *placed; check(placed->term == 1 && placed->index == 2, "the first command follows the leader's no-op at term 1"); }
		check(loop.settle(loop.driver->committed(g, first), error) && !error, "committed completes for the lone voter");
		loop.apply(g);
		auto state = loop.driver->state(g);
		check(state && state->role == Role::Leader && state->committed >= first.index, "the lone voter leads and committed its proposal");
		check(loop.sink.last_committed(g) == first.index && state && state->applied == first.index, "the Sink receives the committed ranges, applied through the proposal");
		std::optional<ReadReady> ready;
		check(loop.settle(loop.driver->read(g), ready, error) && !error && ready && ready->index >= first.index, "a read completes once applied reaches its index");
	}
	{
		Loop loop(disk);
		loop.driver->open(g, options({1}));
		std::exception_ptr error;
		check(loop.host->status(g) == j::GroupStatus::stored, "the group is stored");
		check(loop.settle(loop.driver->recover(g, [](j::ArtifactReader&) {}), error) && !error, "recover completes with no clock advance");
		std::optional<Placement> placed;
		check(loop.settle(loop.driver->propose(g, "after recover"), placed, error) && !error && placed, "a lone voter's first proposal after recover is placed with no clock advance");
		check(placed && placed->term == 2 && placed->index > first.index, "it leads a new term above the recovered log");
		check(loop.scheduler.now() == 0, "no clock advance");
	}
}

// The Driver refuses read leases (read-lease.md, Clock): its Scheduler's clock stops in suspend.
void lease_refused() {
	fl::filesystem disk; Loop loop(disk);
	constexpr GroupId g = 12;
	auto leased = options({1}); leased.timing.lease_drift = 10'000;
	bool threw = false;
	try { loop.driver->open(g, leased); } catch (const std::invalid_argument&) { threw = true; }
	check(threw, "open refuses a group with lease_drift");
	check(loop.driver->groups() == 0 && !loop.driver->state(g), "the refused open leaves no row");
	loop.lone(g);
	check(loop.driver->state(g) && loop.driver->state(g)->role == Role::Leader, "the id opens without lease_drift");
}

// D8, row by row, on a lone voter.
void rows() {
	constexpr GroupId g = 21;
	std::cerr << " rows: not admitted\n";
	{  // a call not yet admitted: unlinked, never submitted
		fl::filesystem disk; Loop loop(disk);
		loop.driver->open(g, options({1}));
		task::cancel_source cancel;
		auto call = loop.start(loop.driver->propose(g, "never", cancel.token()));
		check(!call->done, "a call on a group not yet created waits");
		cancel.request(); loop.run();
		check(call->done && is<task::cancelled>(call->error), "cancelled before admission completes with task::cancelled");
		std::exception_ptr error;
		check(loop.settle(loop.driver->create(g, j::Identity{'R', 'O'}), error) && !error, "create");
		std::optional<Placement> placed;
		check(loop.settle(loop.driver->propose(g, "later"), placed, error) && placed, "a later proposal is placed");
		loop.apply(g);
		check(!committed_command(loop.sink, g, "never") && committed_command(loop.sink, g, "later"), "the cancelled call was never submitted");
	}
	std::cerr << " rows: staged\n";
	{  // accepted by Core, staged, then cancelled: the record is still written and commits
		fl::filesystem disk; Loop loop(disk, true);
		loop.lone(g);
		task::cancel_source cancel;
		auto call = loop.start(loop.driver->propose(g, "staged", cancel.token()));
		check(!call->done && loop.held.held() == 1, "the proposal's record waits in a held turn");
		cancel.request(); loop.run();
		check(call->done && is<task::cancelled>(call->error), "the caller completes with task::cancelled");
		loop.release(); loop.apply(g);
		check(committed_command(loop.sink, g, "staged"), "the cancelled proposal's record is written and commits");
	}
	std::cerr << " rows: committed and read\n";
	{  // committed: unlinked on cancel; read: unlinked on cancel while awaiting the apply
		fl::filesystem disk; Loop loop(disk);
		loop.lone(g);
		std::exception_ptr error; std::optional<Placement> placed;
		check(loop.settle(loop.driver->propose(g, "c"), placed, error) && placed, "placed");
		task::cancel_source cancel;
		auto later = loop.start(loop.driver->committed(g, Placement{placed->term, placed->index + 5}, cancel.token()));
		auto read = loop.start(loop.driver->read(g, cancel.token()));
		check(!later->done && !read->done, "committed waits for its index; read waits for the apply");
		cancel.request(); loop.run();
		check(later->done && is<task::cancelled>(later->error) && read->done && is<task::cancelled>(read->error), "both complete with task::cancelled");
		check(loop.settle(loop.driver->committed(g, *placed), error) && !error, "the entry is unaffected");
		check(loop.settle(loop.driver->committed(g, Placement{placed->term + 1, placed->index}), error) && is<superseded>(error), "another term at the index is superseded");
	}
	std::cerr << " rows: transfer and repair\n";
	{  // transfer_leadership on a lone voter is refused by Core; repair completes at RepairCompleted
		fl::filesystem disk; Loop loop(disk);
		loop.lone(g);
		std::exception_ptr error;
		check(loop.settle(loop.driver->transfer_leadership(g, 2), error) && is<rejected>(error), "a transfer with no target voter is rejected");
		std::optional<Placement> placed;
		check(loop.settle(loop.driver->propose(g, "r"), placed, error) && placed, "placed after the refused transfer: " + what(error));
		loop.apply(g);
		std::optional<RepairCompleted> repaired;
		check(loop.settle(loop.driver->repair(g, LogBoundary{placed->index, placed->term}), repaired, error) && !error && repaired, "repair completes at RepairCompleted");
		check(repaired && repaired->boundary.index == placed->index && repaired->epoch == 1, "at its boundary, in a new epoch");
	}
	std::cerr << " rows: membership\n";
	{  // change_membership is a proposal: it completes at ProposalPlaced
		fl::filesystem disk; Loop loop(disk);
		loop.lone(g);
		Membership next; next.members = {{1, 1, MemberRole::Voter}, {2, 2, MemberRole::Learner}}; next.next_incarnation = 3;
		std::exception_ptr error; std::optional<Placement> placed;
		// A lazy leader (docs/mechanisms/lazy-noop.md): the first change is placed after the
		// term's NoOp, which the Driver appends and commits first.
		auto before = loop.driver->state(g);
		check(before && before->role == Role::Leader && before->last == 0 && before->committed == 0, "a created lone voter leads lazily, no NoOp");
		check(loop.settle(loop.driver->change_membership(g, next), placed, error) && !error && placed, "the first membership change is placed: " + what(error));
		check(placed && placed->term == 1 && placed->index == 2, "after the term's NoOp at 1");
		auto state = loop.driver->state(g);
		check(state && state->membership == next && state->committed == 2 && state->last == 2, "the membership in force is the proposed one, committed");
	}
}

// A2: a change waiting for a lazy leader's NoOp, whose leadership a higher term ends before the
// change reaches the Core, ends as it does on a leader whose NoOp committed at election and
// whose change waited behind a write: the Core rejects it NotLeader.
void lazy_change_lost() {
	constexpr GroupId g = 24;
	Membership next; next.members = {{1, 1, MemberRole::Voter}, {2, 2, MemberRole::Learner}}; next.next_incarnation = 3;
	auto lost = [&](bool lazy) {
		const std::string how = lazy ? "lazy: " : "after a write: ";
		fl::filesystem disk; Loop loop(disk, true);
		loop.lone(g);
		std::shared_ptr<Loop::Started<Placement>> write;
		if (!lazy) {
			std::exception_ptr error; std::optional<Placement> placed;
			check(loop.settle(loop.driver->propose(g, "w"), placed, error) && !error && placed, how + "the first write places the NoOp: " + what(error));
			loop.apply(g);
			write = loop.start(loop.driver->propose(g, "x"));
		}
		auto change = loop.start(loop.driver->change_membership(g, next));
		check(!change->done && loop.held.held() == 1, how + "the change waits behind a held batch: " + what(change->error));
		loop.driver->receive(g, Receive{2, AppendRequest{9, 1, 0, 0, 0, 0, {}}});
		loop.release();
		bool not_leader = false;
		try { if (change->error) { std::rethrow_exception(change->error); } } catch (const rejected& r) { not_leader = r.reason == RejectReason::NotLeader; } catch (...) {}
		check(change->done && not_leader && !change->value, how + "the change is rejected NotLeader: " + what(change->error));
		auto s = loop.driver->state(g);
		check(s && s->role == Role::Follower && s->term == 9 && s->membership != next, how + "a follower in term 9, the membership unchanged");
		check(s && s->committed == (lazy ? 1 : 3), how + "the held batch committed before the term changed");
		if (write) { check(write->done && !write->error, how + "the write behind which the change waited is placed: " + what(write->error)); }
	};
	lost(true);
	lost(false);
}

struct Capture {
	std::string image; std::size_t at = 0; Index through; Term term; std::uint64_t epoch = 0;
	CaptureMetadata metadata() const { return {0, through, term, epoch}; }
	std::size_t read(std::span<char> out) {
		auto n = std::min(out.size(), image.size() - at);
		std::copy_n(image.data() + at, n, out.data()); at += n; return n;
	}
};

// checkpoint: completes at CheckpointPublished; cancelled before publication it is discarded.
void checkpoints() {
	constexpr GroupId g = 31;
	{
		fl::filesystem disk; Loop loop(disk);
		loop.lone(g);
		std::exception_ptr error; std::optional<Placement> placed;
		check(loop.settle(loop.driver->propose(g, "k"), placed, error) && placed, "placed");
		loop.apply(g);
		std::optional<CheckpointPublished> published;
		Capture capture{std::string(100000, 'x'), 0, placed->index, placed->term};
		const bool done = loop.settle(loop.driver->checkpoint(g, 1 << 20, capture), published, error);
		check(done && !error && published, "checkpoint completes at CheckpointPublished: done " + std::to_string(done) + ", " + what(error));
		check(published && published->through == placed->index, "through the capture's boundary");
		check(loop.sink.published.empty(), "the Sink hears nothing a caller awaited");
	}
	{
		fl::filesystem disk; Loop loop(disk, false, true);
		loop.lone(g);
		std::exception_ptr error; std::optional<Placement> placed;
		check(loop.settle(loop.driver->propose(g, "k"), placed, error) && placed, "placed");
		loop.apply(g);
		task::cancel_source cancel;
		auto call = loop.start(loop.driver->checkpoint(g, 1 << 20, Capture{std::string(1000, 'y'), 0, placed->index, placed->term}, cancel.token()));
		check(!call->done && loop.held.held() >= 1, "the checkpoint's artifact IO is held");
		cancel.request(); loop.run();
		check(call->done && is<task::cancelled>(call->error), "cancelled before publication completes with task::cancelled");
		loop.release();
		check(loop.sink.published.empty(), "a checkpoint cancelled before publication is never published");
	}
}


// msg-1: a checkpoint never covers less than an acknowledged record. Checkpoints land at the
// applied index while placed records above it are unapplied, and beside a proposal staged in
// the same held turn; after recovery every placed record above the last checkpoint commits.
void checkpoint_keeps_acknowledged() {
	constexpr GroupId g = 71;
	fl::filesystem disk;
	std::vector<std::pair<std::string, Placement>> acknowledged;
	Index covered = 0;
	{
		Loop loop(disk, true);
		loop.lone(g);
		std::exception_ptr error; std::optional<Placement> placed;
		auto propose = [&](const std::string& command) {
			auto call = loop.start(loop.driver->propose(g, command));
			loop.release();
			check(call->done && !call->error && call->value, "placed: " + command + ": " + what(call->error));
			if (call->value) { acknowledged.emplace_back(command, *call->value); }
		};
		for (int round = 0; round < 4; ++round) {
			propose("applied-" + std::to_string(round));
			loop.apply(g);
			const auto through = loop.sink.last_committed(g);
			const auto term = acknowledged.back().second.term;
			// Acknowledged, committed and handed to the Sink, never applied: above the checkpoint.
			propose("above-" + std::to_string(round) + "a");
			propose("above-" + std::to_string(round) + "b");
			// One more proposal staged in the held turn as the checkpoint starts.
			auto staged = loop.start(loop.driver->propose(g, "staged-" + std::to_string(round)));
			auto checkpoint = loop.start(loop.driver->checkpoint(g, 1 << 20, Capture{std::string(5000, char('a' + round)), 0, through, term}));
			loop.release();
			check(staged->done && !staged->error && staged->value, "the staged proposal is placed: " + what(staged->error));
			if (staged->value) { acknowledged.emplace_back("staged-" + std::to_string(round), *staged->value); }
			check(checkpoint->done && !checkpoint->error && checkpoint->value && checkpoint->value->through == through, "the checkpoint publishes at the applied index: " + what(checkpoint->error));
			if (checkpoint->value) { covered = checkpoint->value->through; }
			loop.apply(g);
		}
		propose("last");
	}
	Loop loop(disk);
	loop.driver->open(g, options({1}));
	std::exception_ptr error;
	check(loop.settle(loop.driver->recover(g, [](j::ArtifactReader&) {}), error) && !error, "recover: " + what(error));
	loop.apply(g);
	std::size_t above = 0;
	for (const auto& [command, placement] : acknowledged) {
		if (placement.index <= covered) { continue; }
		++above;
		check(committed_command(loop.sink, g, command), "acknowledged record " + command + " at " + std::to_string(placement.index) + " survives recovery above checkpoint " + std::to_string(covered));
		check(loop.settle(loop.driver->committed(g, placement), error) && !error, "and commits with its term: " + command + ": " + what(error));
	}
	check(covered > 0 && above >= 4, "checkpoints published and acknowledged records above the last one: " + std::to_string(above));
}
// Close: waiters holding no staged record complete with `closed`; an admitted proposal
// completes when its record is written; late plain calls are dropped and counted.
void close_rows() {
	constexpr GroupId g = 41;
	fl::filesystem disk; Loop loop(disk, true);
	loop.lone(g);
	auto staged = loop.start(loop.driver->propose(g, "staged"));
	auto queued = loop.start(loop.driver->propose(g, "queued"));
	auto later = loop.start(loop.driver->committed(g, Placement{1, 100}));
	auto read = loop.start(loop.driver->read(g));
	// The other kinds, queued behind the staged turn: linked, none admitted.
	Membership next; next.members = {{1, 1, MemberRole::Voter}, {2, 2, MemberRole::Learner}}; next.next_incarnation = 3;
	auto membership = loop.start(loop.driver->change_membership(g, next));
	auto transfer = loop.start(loop.driver->transfer_leadership(g, 2));
	auto repair = loop.start(loop.driver->repair(g, LogBoundary{1, 1}));
	auto checkpoint = loop.start(loop.driver->checkpoint(g, 1 << 20, Capture{std::string(1000, 'c'), 0, 1, 1}));
	std::vector<std::pair<const char*, std::function<std::pair<bool, std::exception_ptr>()>>> others{
		{"change_membership", [&] { return std::pair{membership->done, membership->error}; }},
		{"transfer_leadership", [&] { return std::pair{transfer->done, transfer->error}; }},
		{"repair", [&] { return std::pair{repair->done, repair->error}; }},
		{"checkpoint", [&] { return std::pair{checkpoint->done, checkpoint->error}; }},
	};
	check(loop.held.held() == 1 && !staged->done && !queued->done && !later->done && !read->done, "one proposal staged, the rest waiting");
	for (auto& [name, result] : others) { check(!result().first, std::string(name) + " waits, linked: " + what(result().second)); }
	auto closing = loop.start(loop.driver->close(g));
	check(queued->done && is<closed>(queued->error), "a call not yet admitted completes with closed");
	check(later->done && is<closed>(later->error) && read->done && is<closed>(read->error), "committed and read complete with closed");
	for (auto& [name, result] : others) { auto [done, error] = result(); check(done && is<closed>(error), std::string(name) + " completes with closed: " + what(error)); }
	check(!staged->done && !closing->done, "the staged proposal drains; close waits for it: " + what(staged->error));
	auto refused = loop.start(loop.driver->propose(g, "refused"));
	check(refused->done && is<closed>(refused->error), "a call on a closing group completes with closed");
	loop.release();
	check(staged->done && !staged->error && staged->value && staged->value->index > 0, "the staged proposal completes with its placement once written: " + what(staged->error));
	check(closing->done && !closing->error, "close completes once the group drained");
	check(!loop.driver->state(g), "the group's state is freed");
	loop.driver->receive(g, Receive{2, VoteRequest{9, 0, 0}}); loop.driver->applied(g, Applied{1});
	check(loop.driver->dropped(g) == 2, "a late receive and applied are dropped and counted");
}

// A fenced group completes every waiter with `fenced`; shutdown cancels the rest.
void fence_and_shutdown() {
	constexpr GroupId g = 51, h = 52;
	fl::filesystem disk; Loop loop(disk);
	loop.lone(g); loop.lone(h);
	std::exception_ptr error; std::optional<Placement> placed;
	check(loop.settle(loop.driver->propose(g, "f"), placed, error) && placed, "placed");
	auto read = loop.start(loop.driver->read(g));
	loop.driver->application_failed(g, loop.sink.last_committed(g), "the application failed");
	loop.run();
	check(read->done && is<fenced>(read->error), "a waiter on a fenced group completes with fenced");
	check(!loop.sink.fenced.empty() && loop.sink.fenced.back().first == g, "the Sink hears Fenced");
	check(loop.settle(loop.driver->propose(h, "w"), placed, error) && placed, "placed on the other group");
	auto waiting = loop.start(loop.driver->read(h));  // its range is committed, not yet applied
	check(!waiting->done, "a read waits for its apply");
	loop.stop.request(task::cancel_reason::shutdown); loop.run();
	check(waiting->done && is<task::cancelled>(waiting->error), "shutdown completes a waiter with task::cancelled");
	auto refused = loop.start(loop.driver->propose(h, "x"));
	check(refused->done && is<task::cancelled>(refused->error), "a call after shutdown completes with task::cancelled");
	auto closing = loop.start(loop.driver->close(h));
	check(closing->done && is<task::cancelled>(closing->error), "close after shutdown completes with task::cancelled: " + what(closing->error));
	check(loop.driver->waiting_groups().empty(), "and links no waiter on the stopped loop");
}

// A Sink that throws mid-batch fences the group: nothing after the throw is silently lost.
void sink_throws() {
	constexpr GroupId g = 61;
	fl::filesystem disk; Loop loop(disk);
	loop.lone(g);
	loop.sink.throw_committed = true;
	std::exception_ptr error; std::optional<Placement> placed;
	loop.settle(loop.driver->propose(g, "lost"), placed, error);
	loop.run();
	check(!loop.sink.fenced.empty() && loop.sink.fenced.back().first == g, "the group fences when its Sink throws, and the Sink hears Fenced");
	loop.sink.throw_committed = false;
	check(loop.settle(loop.driver->propose(g, "after"), placed, error) && is<fenced>(error), "a later call completes with fenced: " + what(error));
}

// D9: a learner promoted to witness is a data member until the promotion is in force at a
// range's position. A Committed range below an appended promotion goes to the Sink, so a later
// term that truncates the promotion leaves the apply index at what the application received.
void truncated_promotion() {
	constexpr GroupId g = 71;
	fl::filesystem disk; Loop loop(disk);
	loop.current = g;
	loop.driver->open(g, options({}, 4));
	std::exception_ptr error;
	check(loop.settle(loop.driver->create(g, j::Identity{'J', 'L'}), error) && !error, "a joiner creates its group");
	const Membership founding{{{1, 1, MemberRole::Voter}, {2, 2, MemberRole::Voter}, {3, 3, MemberRole::Witness}}, 4, 0};
	Membership learner = founding; learner.members.push_back({4, 4, MemberRole::Learner}); learner.next_incarnation = 5;
	Membership promoted = learner; promoted.members.back().role = MemberRole::Witness; promoted.leaving = 3;
	auto configuration = [](Index index, const Membership& m) { return Entry{index, 1, EntryKind::Configuration, encode_membership(m)}; };
	// Leader 1, term 1: the learner's own entry, a command, and the promotion; commit below it.
	loop.driver->receive(g, Receive{1, AppendRequest{1, 101, 0, 0, 3, 0, {Entry{1, 1, EntryKind::NoOp, {}}, configuration(2, learner), Entry{3, 1, EntryKind::Command, "a"}, configuration(4, promoted)}}});
	loop.release();
	auto s = loop.driver->state(g);
	check(s && s->committed == 3, "the learner committed through 3 with the promotion appended at 4");
	check(s && s->applied <= loop.sink.last_committed(g), "the apply index stays within what the Sink received, below an appended promotion: applied " +
		std::to_string(s ? s->applied : 0) + ", delivered " + std::to_string(loop.sink.last_committed(g)));
	loop.apply(g);
	// Leader 2, term 2, never saw the promotion: its no-op at 4 truncates it.
	loop.driver->receive(g, Receive{2, AppendRequest{2, 102, 3, 1, 4, 0, {Entry{4, 2, EntryKind::NoOp, {}}}}});
	loop.release();
	loop.apply(g);
	s = loop.driver->state(g);
	const auto* self = s ? find_member(s->membership, 4) : nullptr;
	check(self && self->role == MemberRole::Learner, "the truncated promotion leaves node 4 a learner");
	check(s && s->applied == 4 && loop.sink.last_committed(g) == 4, "the learner's application received every index through its apply index");
	Index next = 1;
	for (const auto& [id, c] : loop.sink.committed) {
		if (id != g) { continue; }
		check(c.first == next, "each Committed range starts after the last one the application received");
		next = c.entries.empty() ? next : c.entries.back().index + 1;
	}
}

// D9 both ways on one joiner, node 4: a learner at 2, promoted to witness at 4 (replacing
// witness 3), removed at 7. Leader 1, term 1, sends two entries per request, its data voters
// matched through the commit index; Core delivers two entries per Committed range.
namespace witness_case {
const Membership founding{{{1, 1, MemberRole::Voter}, {2, 2, MemberRole::Voter}, {3, 3, MemberRole::Witness}}, 4, 0};
const Membership learner{{{1, 1, MemberRole::Voter}, {2, 2, MemberRole::Voter}, {3, 3, MemberRole::Witness}, {4, 4, MemberRole::Learner}}, 5, 0};
const Membership promoted{{{1, 1, MemberRole::Voter}, {2, 2, MemberRole::Voter}, {3, 3, MemberRole::Witness}, {4, 4, MemberRole::Witness}}, 5, 3};
const Membership removed{{{1, 1, MemberRole::Voter}, {2, 2, MemberRole::Voter}, {3, 3, MemberRole::Witness}}, 5, 0};
Entry configuration(Index index, const Membership& m) { return Entry{index, 1, EntryKind::Configuration, encode_membership(m)}; }
Entry command(Index index) { return Entry{index, 1, EntryKind::Command, "c" + std::to_string(index)}; }
GroupOptions group_options() { auto o = options({}, 4); o.limits.rpc_entries = 2; return o; }
void append(Loop& loop, GroupId g, Token rpc, Index previous, Index commit, std::vector<Entry> entries) {
	loop.driver->receive(g, Receive{1, AppendRequest{1, rpc, previous, previous ? 1u : 0u, commit, 0, std::move(entries), commit}});
	loop.release();
}
// Ranges [1..2] (a learner's), [3..4] (ending at the promotion) and [5..6], all committed.
void promote(Loop& loop, GroupId g) {
	loop.current = g;
	loop.driver->open(g, group_options());
	std::exception_ptr error;
	check(loop.settle(loop.driver->create(g, j::Identity{'W', 'R'}), error) && !error, "a joiner creates its group");
	append(loop, g, 1, 0, 0, {Entry{1, 1, EntryKind::NoOp, {}}, configuration(2, learner)});
	append(loop, g, 2, 2, 0, {command(3), configuration(4, promoted)});
	append(loop, g, 3, 4, 0, {command(5), command(6)});
	append(loop, g, 4, 6, 6, {});
	loop.apply(g);
}
// The application received exactly `through` (1..through, contiguous) and the apply index is `applied`.
void expect(Loop& loop, GroupId g, Index first, Index through, Index applied, const std::string& when) {
	auto s = loop.driver->state(g);
	std::string ranges;
	Index next = first;
	bool contiguous = true;
	for (const auto& [id, c] : loop.sink.committed) {
		if (id != g || c.entries.empty()) { continue; }
		ranges += " [" + std::to_string(c.first) + ".." + std::to_string(c.entries.back().index) + "]";
		contiguous = contiguous && c.first == next;
		next = c.entries.back().index + 1;
	}
	const auto delivered = loop.sink.last_committed(g);
	const auto seen = when + ": committed " + std::to_string(s ? s->committed : 0) + ", applied " + std::to_string(s ? s->applied : 0) + ", Sink" + ranges;
	check(contiguous, seen + "; each range the Sink received starts after the last");
	check(delivered == through, seen + "; the Sink received through " + std::to_string(through));
	check(s && s->committed == applied && s->applied == applied, seen + "; the apply index reaches " + std::to_string(applied));
}
}  // namespace witness_case

// A promotion counts from the range that ends at it: [3..4] is the witness's, [1..2] the
// application's. Judging at a range's first index or at the commit index fails this.
void witness_promotion() {
	constexpr GroupId g = 81;
	fl::filesystem disk; Loop loop(disk);
	witness_case::promote(loop, g);
	witness_case::expect(loop, g, 1, 2, 6, "promoted at 4");
}

// The witness's removal at 7 is in force at the ends of [7..8] and [9..9]: both are the witness's
// own, so the application, which holds nothing past 2, receives neither.
void witness_removal() {
	constexpr GroupId g = 82;
	fl::filesystem disk; Loop loop(disk);
	witness_case::promote(loop, g);
	witness_case::append(loop, g, 5, 6, 6, {witness_case::configuration(7, witness_case::removed), witness_case::command(8)});
	witness_case::append(loop, g, 6, 8, 9, {witness_case::command(9)});
	loop.apply(g);
	auto s = loop.driver->state(g);
	check(s && !find_member(s->membership, 4), "node 4 is removed at 7");
	witness_case::expect(loop, g, 1, 2, 9, "removed at 7");
}

// After a restart from the witness's checkpoint at 6, its removal's range [7..7] is still its own.
void witness_removal_restart() {
	constexpr GroupId g = 83;
	fl::filesystem disk;
	{
		Loop loop(disk);
		witness_case::promote(loop, g);
		std::exception_ptr error; std::optional<CheckpointPublished> published;
		check(loop.settle(loop.driver->checkpoint(g, 1 << 20, Capture{"witness", 0, 6, 1}), published, error) && !error && published && published->through == 6,
			"the witness checkpoints at 6: " + what(error));
	}
	Loop loop(disk);
	loop.current = g;
	loop.driver->open(g, witness_case::group_options());
	std::exception_ptr error;
	check(loop.settle(loop.driver->recover(g, [](j::ArtifactReader&) {}), error) && !error, "recover: " + what(error));
	loop.apply(g);
	witness_case::append(loop, g, 7, 6, 7, {witness_case::configuration(7, witness_case::removed)});
	loop.apply(g);
	witness_case::expect(loop, g, 7, 0, 7, "removed at 7 after a restart at 6");
}

// A1: GroupState's latest and committed membership on joiner 4, fed by hand: a change appended
// and not committed is only the latest; committed, it is both; a conflicting leader's truncation
// takes the latest back to the earlier change, still uncommitted, then to the committed one;
// a restart restores both from the log and the durable commit index.
namespace committed_case {
Membership learners(std::vector<NodeId> extra) {
	Membership m{{{1, 1, MemberRole::Voter}, {2, 2, MemberRole::Voter}, {3, 3, MemberRole::Voter}}, 4, 0};
	for (auto id : extra) { m.members.push_back({id, id, MemberRole::Learner}); m.next_incarnation = id + 1; }
	return m;
}
const Membership m1 = learners({4}), m2 = learners({4, 5}), m3 = learners({4, 5, 6}), m4 = learners({4, 5, 6, 7});
const Membership m5 = [] { auto m = learners({4}); m.next_incarnation = 6; return m; }();  // 5 removed from m2
Entry configuration(Index index, Term term, const Membership& m) { return Entry{index, term, EntryKind::Configuration, encode_membership(m)}; }
void append(Loop& loop, GroupId g, NodeId leader, Term term, Token rpc, LogBoundary previous, Index commit, std::vector<Entry> entries) {
	loop.driver->receive(g, Receive{leader, AppendRequest{term, rpc, previous.index, previous.term, commit, 0, std::move(entries)}});
	loop.release();
	loop.apply(g);
}
void expect(Loop& loop, GroupId g, const Membership& latest, const Membership& committed, Index commit, const std::string& when) {
	auto s = loop.driver->state(g);
	check(s && s->committed == commit, when + ": committed through " + std::to_string(commit) + ", got " + std::to_string(s ? s->committed : 0));
	check(s && s->membership == latest, when + ": the latest membership");
	check(s && s->committed_membership == committed, when + ": the committed membership");
}
}  // namespace committed_case

void committed_membership() {
	using namespace committed_case;
	constexpr GroupId g = 91;
	fl::filesystem disk;
	{
		Loop loop(disk);
		loop.current = g;
		loop.driver->open(g, options({}, 4));
		std::exception_ptr error;
		check(loop.settle(loop.driver->create(g, j::Identity{'C', 'M'}), error) && !error, "a joiner creates its group");
		expect(loop, g, Membership{}, Membership{}, 0, "created");
		append(loop, g, 1, 1, 1, {0, 0}, 2, {Entry{1, 1, EntryKind::NoOp, {}}, configuration(2, 1, m1), Entry{3, 1, EntryKind::Command, "a"}, configuration(4, 1, m2)});
		expect(loop, g, m2, m1, 2, "m2 appended at 4, commit 2");
		append(loop, g, 1, 1, 2, {4, 1}, 4, {});
		expect(loop, g, m2, m2, 4, "m2 committed");
		append(loop, g, 1, 1, 3, {4, 1}, 4, {configuration(5, 1, m3), Entry{6, 1, EntryKind::Command, "b"}, configuration(7, 1, m4)});
		expect(loop, g, m4, m2, 4, "m3 at 5 and m4 at 7 appended");
		// Leader 2, term 2, holds 5 and 6 but not 7: its NoOp at 7 truncates m4.
		append(loop, g, 2, 2, 4, {6, 1}, 4, {Entry{7, 2, EntryKind::NoOp, {}}});
		expect(loop, g, m3, m2, 4, "leader 2 truncated m4");
		// Leader 3, term 3, holds through 4: its NoOp at 5 truncates m3.
		append(loop, g, 3, 3, 5, {4, 1}, 4, {Entry{5, 3, EntryKind::NoOp, {}}});
		expect(loop, g, m2, m2, 4, "leader 3 truncated m3");
		append(loop, g, 3, 3, 6, {5, 3}, 5, {configuration(6, 3, m5)});
		expect(loop, g, m5, m2, 5, "m5 appended at 6, commit 5");
	}
	Loop loop(disk);
	loop.current = g;
	loop.driver->open(g, options({}, 4));
	std::exception_ptr error;
	check(loop.settle(loop.driver->recover(g, [](j::ArtifactReader&) {}), error) && !error, "recover: " + what(error));
	loop.apply(g);
	expect(loop, g, m5, m2, 5, "recovered");
	append(loop, g, 3, 3, 7, {6, 3}, 6, {});
	expect(loop, g, m5, m5, 6, "m5 committed after the restart");
}

// A1: a lone voter's change is committed once its batch is durable, after the lazy leader's
// NoOp: while the NoOp's batch is held both memberships are the founding one; while the
// change's batch is held it is only the latest; once durable it is both.
void committed_membership_lone() {
	constexpr GroupId g = 92;
	fl::filesystem disk; Loop loop(disk, true);
	loop.lone(g);
	const Membership founding{{{1, 1, MemberRole::Voter}}, 2, 0};
	const Membership next{{{1, 1, MemberRole::Voter}, {2, 2, MemberRole::Learner}}, 3, 0};
	auto s = loop.driver->state(g);
	check(s && s->role == Role::Leader && s->last == 0 && s->membership == founding && s->committed_membership == founding, "a lazy lone leader, founding membership");
	auto change = loop.start(loop.driver->change_membership(g, next));
	s = loop.driver->state(g);
	check(!change->done && loop.held.held() == 1 && s && s->last == 1 && s->committed == 0, "the NoOp's batch is held, the change waits: " + what(change->error));
	check(s && s->membership == founding && s->committed_membership == founding, "both memberships are the founding one behind the NoOp");
	// The NoOp's turn completes one primitive at a time until it commits.
	for (int n = 0; n < 100 && loop.held.held() && loop.driver->state(g)->committed < 1; ++n) { loop.held.complete(loop.held.tickets().front()); loop.run(); }
	s = loop.driver->state(g);
	check(!change->done && loop.held.held() >= 1 && s && s->last == 2 && s->committed == 1, "the NoOp committed and the change's batch is held: last " +
		std::to_string(s ? s->last : 0) + ", committed " + std::to_string(s ? s->committed : 0) + ", held " + std::to_string(loop.held.held()));
	check(s && s->membership == next && s->committed_membership == founding, "the appended change is only the latest");
	loop.release();
	s = loop.driver->state(g);
	check(change->done && !change->error && change->value && change->value->index == 2, "the change is placed at 2: " + what(change->error));
	check(s && s->committed == 2 && s->membership == next && s->committed_membership == next, "durable, the lone voter's change is committed at once");
}

// A wake() from another thread ends the blocking entry's sleep toward an operation deadline
// within 50 ms (journal turn-seal.md): a journal group beside the Driver's, sealed on the same
// turn driver, gets its open record written and the work's wait returns, round after round. A
// deaf entry sleeps until its deadline's wheel pass; the first such round ends the case.
void entry_wake_threads() {
	constexpr int rounds = 20;
	constexpr std::uint64_t other = 77;
	constexpr auto budget = std::chrono::milliseconds(50);
	fl::filesystem disk;
	task::blocking_scheduler scheduler;
	j::InlineCompletion io;
	j::Host host(host_io(disk), host_identity, j::HostOptions{1, turn_options});
	Sink sink;
	Driver<Sink> driver(Seams{task::scheduler_ref::of(scheduler), j::completion_ref::of(io), host, 0, 7}, sink);
	auto& turns = driver.turns();
	struct Open { std::mutex mutex; std::string payload; std::uint64_t sequence = 0; } open;
	turns.seal(other, [&](std::uint64_t, bool) -> std::optional<j::TurnRecord> {
		std::lock_guard hold(open.mutex);
		if (open.payload.empty()) { return std::nullopt; }
		return j::TurnRecord{other, open.sequence, j::TurnRecordKind::Batch, std::exchange(open.payload, {})};
	});
	auto wait = [](task::blocking_scheduler& s, j::TurnDriver& t, std::uint64_t sequence, std::atomic<bool>& waiting) -> task::task<void> {
		task::deadline<task::blocking_scheduler> limit(s, std::chrono::steady_clock::now() + std::chrono::seconds(2));
		waiting.store(true, std::memory_order_release);
		co_await t.durable(other, sequence, limit.token());  // the sealer has nothing yet: the entry sleeps
	};
	int durable = 0;
	auto slowest = std::chrono::steady_clock::duration::zero();
	for (int round = 0; round < rounds; ++round) {
		const auto sequence = turns.sequence(other) + 1;
		std::atomic<bool> waiting{false};
		std::atomic<std::chrono::steady_clock::rep> woken{0};
		std::thread writer([&] {
			while (!waiting.load(std::memory_order_acquire)) { std::this_thread::yield(); }
			std::this_thread::sleep_for(std::chrono::milliseconds(2));
			std::lock_guard hold(open.mutex);
			open.sequence = sequence; open.payload = "w";
			woken.store(std::chrono::steady_clock::now().time_since_epoch().count(), std::memory_order_release);
			turns.wake();  // the record's first transaction, under its mutex
		});
		bool ok = true;
		try { run(driver, scheduler, wait(scheduler, turns, sequence, waiting)); ++durable; }
		catch (const std::exception& error) { ok = false; check(false, std::string("a woken round threw: ") + error.what()); }
		const auto returned = std::chrono::steady_clock::now();
		waiting.store(true, std::memory_order_release);  // a round that threw first still frees the writer
		writer.join();
		const auto latency = returned - std::chrono::steady_clock::time_point(std::chrono::steady_clock::duration(woken.load(std::memory_order_acquire)));
		slowest = std::max(slowest, latency);
		if (!ok || latency >= budget) { break; }
	}
	check(durable == rounds && turns.sequence(other) == std::uint64_t(rounds), "every woken record is durable (" + std::to_string(durable) + " of " + std::to_string(rounds) + ")");
	check(slowest < budget, "each wake ends the entry's sleep within 50 ms");
	std::cerr << " entry_wake_threads: slowest wake to return " << std::chrono::duration_cast<std::chrono::microseconds>(slowest).count() << " us\n";
}

// Quiescence A2 (docs/mechanisms/quiescence.md): groups following leader 1 at rest arm no
// timer. Driver::leader_gone(1), the node-pair detector's report, makes every one of them drop
// that leader and campaign (a pre-vote) within its election timeout; a report of another node
// changes none of them.
void leader_gone() {
	constexpr GroupId first = 91, groups = 8;
	fl::filesystem disk; Loop loop(disk);
	auto quiescent = [] { auto o = options({1, 2, 3}, 2); o.timing.quiesce = true; return o; };
	for (GroupId g = first; g < first + groups; ++g) {
		loop.current = g;
		loop.driver->open(g, quiescent());
		std::exception_ptr error;
		check(loop.settle(loop.driver->create(g, j::Identity{'Q', static_cast<char>(g)}), error) && !error, "create");
		// Leader 1's empty append in term 1: its commit covers this follower's whole log.
		loop.driver->receive(g, Receive{1, AppendRequest{1, 1, 0, 0, 0, 0, {}}});
		loop.release();
	}
	auto following = [&](NodeId leader) {
		std::size_t n = 0;
		for (GroupId g = first; g < first + groups; ++g) { auto s = loop.driver->state(g); n += s && s->role == Role::Follower && s->leader == leader; }
		return n;
	};
	auto prevotes = [&] {
		std::set<GroupId> campaigning;
		for (const auto& [g, send] : loop.sink.sent) { if (std::holds_alternative<PreVoteRequest>(send.message)) { campaigning.insert(g); } }
		return campaigning.size();
	};
	check(following(1) == groups, "every group follows leader 1");
	check(loop.driver->armed_group_timers() == 0, "groups at rest arm no timer: " + std::to_string(loop.driver->armed_group_timers()));
	for (int n = 0; n < 10; ++n) { loop.scheduler.advance(1'000'000'000); loop.run(); }
	check(prevotes() == 0 && following(1) == groups, "at rest, ten seconds pass with no campaign");
	loop.driver->leader_gone(2); loop.release();
	check(following(1) == groups && loop.driver->armed_group_timers() == 0, "a report of another node changes none");
	loop.driver->leader_gone(1); loop.release();
	check(following(0) == groups, "every group drops leader 1: " + std::to_string(following(0)) + " of " + std::to_string(groups));
	check(loop.driver->armed_group_timers() == groups, "and arms its election timer");
	loop.scheduler.advance(compact.election_max * 1'000'000); loop.run();
	check(prevotes() == groups, "each campaigns within its election timeout: " + std::to_string(prevotes()) + " of " + std::to_string(groups));
}

// Quiescence: a group fenced on a live node tells its other members Gone in its term; a follower
// at rest hearing Gone from its leader drops it and campaigns within its election timeout, as on
// LeaderGone, while Gone from another member changes nothing.
void fence_tells_peers() {
	constexpr GroupId fenced_group = 101, following = 102;
	fl::filesystem disk; Loop loop(disk);
	auto quiescent = [] { auto o = options({1, 2, 3}, 2); o.timing.quiesce = true; return o; };
	for (GroupId g : {fenced_group, following}) {
		loop.current = g;
		loop.driver->open(g, quiescent());
		std::exception_ptr error;
		check(loop.settle(loop.driver->create(g, j::Identity{'F', static_cast<char>(g)}), error) && !error, "create");
	}
	// Leader 1's entry, committed: the application fails at it and the group fences.
	loop.driver->receive(fenced_group, Receive{1, AppendRequest{1, 1, 0, 0, 1, 0, {Entry{1, 1, EntryKind::Command, "x"}}}});
	loop.release();
	loop.driver->receive(following, Receive{1, AppendRequest{1, 1, 0, 0, 0, 0, {}}});
	loop.release();
	auto told = [&](GroupId g) {
		std::set<NodeId> peers;
		for (const auto& [id, send] : loop.sink.sent) {
			if (auto gone = std::get_if<Gone>(&send.message); id == g && gone && gone->term == 1) { peers.insert(send.peer); }
		}
		return peers;
	};
	check(told(fenced_group).empty(), "no Gone before the fence");
	loop.driver->application_failed(fenced_group, loop.sink.last_committed(fenced_group), "the application failed");
	loop.run();
	check(!loop.sink.fenced.empty() && loop.sink.fenced.back().first == fenced_group, "the group fences");
	check(told(fenced_group) == std::set<NodeId>{1, 3}, "and tells its other members Gone in its term");
	auto state = [&] { return loop.driver->state(following); };
	check(state()->resting && state()->leader == 1 && loop.driver->armed_group_timers() == 0, "the other group follows leader 1 at rest");
	loop.driver->receive(following, Receive{3, Gone{1}}); loop.release();
	check(state()->leader == 1 && state()->resting, "Gone from another member changes nothing");
	loop.driver->receive(following, Receive{1, Gone{1}}); loop.release();
	check(state()->leader == 0 && !state()->resting && loop.driver->armed_group_timers() == 1, "Gone from its leader drops it and arms the election timer");
	loop.scheduler.advance(compact.election_max * 1'000'000); loop.run();
	bool campaigned = false;
	for (const auto& [g, send] : loop.sink.sent) { campaigned |= g == following && std::holds_alternative<PreVoteRequest>(send.message); }
	check(campaigned, "and it campaigns within its election timeout");
}

// A group's Flow reaches its Core, on create and on recover. A three-voter leader whose peers
// have answered once (verified) and then fall silent keeps up to Flow::pipeline appends of at most
// Flow::frame_bytes in flight to each; the default Flow keeps one, up to rpc_bytes.
namespace flow_case {
constexpr std::size_t entry_bytes = 16 << 10, entries = 200;
const j::TurnLogOptions turns{8 << 20, 4096, 1, 4, 1 << 20};
GroupOptions group_options(Flow flow) {
	auto o = options({1, 2, 3});
	o.limits.command_bytes = 128 << 10; o.limits.rpc_bytes = 1 << 20; o.limits.log_bytes = 64 << 20; o.limits.log_entries = 1024; o.limits.rpc_entries = 64;
	o.scheduling.flow = flow;
	return o;
}
// The peers answer every vote and append at once, until silenced; each round applies what committed.
struct Peers {
	Loop& loop; GroupId g; std::size_t seen = 0; bool silent = false;
	void pump() {
		for (;;) {
			loop.release();
			const auto from = seen; seen = loop.sink.sent.size();
			if (from == seen) { return; }
			for (auto i = from; i < seen; ++i) {
				const auto& send = loop.sink.sent[i].second;
				std::optional<Message> reply;
				if (auto r = std::get_if<PreVoteRequest>(&send.message)) { reply = PreVoteResponse{r->term - 1, r->term, true}; }
				else if (auto r = std::get_if<VoteRequest>(&send.message)) { reply = VoteResponse{r->term, true}; }
				else if (auto r = std::get_if<AppendRequest>(&send.message); r && !silent) {
					const Index through = r->previous + r->entries.size();
					reply = AppendResponse{r->term, r->rpc, true, through, through + 1, r->read_probe};
				}
				if (reply) { loop.driver->receive(g, Receive{send.peer, std::move(*reply)}); }
			}
			loop.apply(g);
		}
	}
	void lead() {
		for (int n = 0; n < 1000; ++n) {
			auto s = loop.driver->state(g);
			if (s && s->role == Role::Leader && s->committed >= 1) { return; }
			loop.scheduler.advance(1'000'000); loop.run(); pump();
		}
		check(false, "the group leads");
	}
};
// The appends to peer 2 sent from `from`: how many, and the most bytes one carries.
struct Flights { std::size_t flights = 0, largest = 0; };
Flights appends(const Loop& loop, GroupId g, std::size_t from) {
	Flights out;
	for (auto i = from; i < loop.sink.sent.size(); ++i) {
		const auto& [id, send] = loop.sink.sent[i];
		auto r = std::get_if<AppendRequest>(&send.message);
		if (id != g || send.peer != 2 || !r || r->entries.empty()) { continue; }
		std::size_t bytes = 0; for (const auto& e : r->entries) { bytes += e.payload.size(); }
		++out.flights; out.largest = std::max(out.largest, bytes);
	}
	return out;
}
// With the peers silent, a backlog of proposals fills the pipeline; once they answer, the
// backlog goes in frames of up to the frame cap (rpc_bytes when it is 0, paced up to it).
void burst(Loop& loop, GroupId g, Flow flow, const std::string& when) {
	Peers peers{loop, g};
	peers.lead();
	std::exception_ptr error;
	std::optional<Placement> placed;
	check(loop.settle(loop.driver->propose(g, "warm"), placed, error) && !error && placed, when + ": a warm-up proposal is placed");
	peers.pump();
	peers.silent = true;
	const auto mark = loop.sink.sent.size();
	for (std::size_t i = 0; i < entries; ++i) {
		check(loop.settle(loop.driver->propose(g, std::string(entry_bytes, char('a' + i % 26))), placed, error) && !error && placed, when + ": a proposal is placed");
	}
	const auto full = appends(loop, g, mark);
	check(full.flights == flow.pipeline, when + ": " + std::to_string(flow.pipeline) + " appends in flight to a silent peer, not " + std::to_string(full.flights));
	check(full.largest <= entry_bytes * 2, when + ": each carries what was proposed since: " + std::to_string(full.largest));
	peers.silent = false; peers.seen = mark;
	peers.pump();
	const auto drained = appends(loop, g, mark);
	const std::size_t cap = flow.frame_bytes ? flow.frame_bytes : std::size_t{1} << 20;
	if (flow.frame_bytes) {
		check(drained.largest <= cap && drained.largest + entry_bytes > cap, when + ": the backlog goes in frames of up to " + std::to_string(cap) + " bytes, the largest " + std::to_string(drained.largest));
	} else {
		check(drained.largest > std::size_t{256} << 10 && drained.largest <= cap, when + ": the backlog goes in frames above 256 KiB, up to " + std::to_string(cap) + ": the largest " + std::to_string(drained.largest));
	}
	auto s = loop.driver->state(g);
	check(s && s->committed >= entries, when + ": the backlog commits");
}
}  // namespace flow_case

void flow_reaches_core() {
	const Flow piped{4, std::uint64_t{4} << 20, 256 << 10}, plain{};
	for (const auto& [name, flow] : {std::pair<const char*, Flow>{"pipelined", piped}, {"default", plain}}) {
		constexpr GroupId g = 111;
		fl::filesystem disk;
		{
			Loop loop(disk, false, false, 7, flow_case::turns);
			loop.current = g;
			loop.driver->open(g, flow_case::group_options(flow));
			std::exception_ptr error;
			check(loop.settle(loop.driver->create(g, j::Identity{'F', 'L'}), error) && !error, std::string(name) + ": create");
			flow_case::burst(loop, g, flow, std::string(name) + " on create");
		}
		Loop loop(disk, false, false, 7, flow_case::turns);
		loop.current = g;
		loop.driver->open(g, flow_case::group_options(flow));
		std::exception_ptr error;
		check(loop.settle(loop.driver->recover(g, [](j::ArtifactReader&) {}), error) && !error, std::string(name) + ": recover");
		flow_case::burst(loop, g, flow, std::string(name) + " on recover");
	}
	// An invalid flow is refused when the group opens.
	fl::filesystem disk; Loop loop(disk, false, false, 7, flow_case::turns);
	auto o = flow_case::group_options(Flow{0});
	check(throws_as([&] { loop.driver->open(1, o); }, [](std::exception_ptr e) { return is<std::invalid_argument>(e); }), "a Flow with no pipeline is refused");
}

// GroupState::last is the log end (the worker's last_index) once recover returns: from a plain
// log, and from a checkpoint plus a tail above it; it advances with appends.
void group_last() {
	constexpr GroupId g = 81;
	fl::filesystem disk;
	std::exception_ptr error;
	auto recover = [&](Loop& loop) {
		loop.driver->open(g, options({1}));
		check(loop.settle(loop.driver->recover(g, [](j::ArtifactReader&) {}), error) && !error, "recover: " + what(error));
	};
	auto place = [&](Loop& loop, GroupId id, const std::string& command) {
		std::optional<Placement> placed;
		check(loop.settle(loop.driver->propose(id, command), placed, error) && !error && placed, "placed " + command + ": " + what(error));
		loop.apply(id);
		return placed;
	};
	Index last = 0;
	// A lone voter elects itself lazily (docs/mechanisms/lazy-noop.md): its first write places
	// the term's no-op ahead of it.
	{  // a plain log of N entries: the leader's no-op, then N-1 commands, none checkpointed
		Loop loop(disk);
		loop.lone(g);
		check(loop.driver->state(g)->last == 0, "a created lone voter's log is empty until its first write: " + std::to_string(loop.driver->state(g)->last));
		for (int n = 0; n < 5; ++n) {
			auto placed = place(loop, g, "c" + std::to_string(n));
			check(placed && loop.driver->state(g)->last == placed->index, "last advances with append " + std::to_string(n));
			if (placed) { last = placed->index; }
		}
		check(last == 6, "five commands follow the no-op: " + std::to_string(last));
	}
	{
		Loop loop(disk);
		recover(loop);
		auto s = loop.driver->state(g);
		// The recovered lone voter leads a new term lazily: its log is the log it read.
		check(s && s->last == last, "recovered from a plain log, last is its end: " + std::to_string(s ? s->last : 0) + " of " + std::to_string(last));
		auto placed = place(loop, g, "after");
		check(placed && loop.driver->state(g)->last == placed->index && placed->index == last + 2, "and its first write follows the new term's no-op");
		if (placed) { last = placed->index; }
	}
	{  // a checkpoint at the applied index, then a tail above it
		Loop loop(disk);
		recover(loop);
		auto s = loop.driver->state(g);
		check(s && s->last == last, "recovered again, last is the log read: " + std::to_string(s ? s->last : 0));
		place(loop, g, "term");  // the new term's no-op and an entry: the checkpoint's through is in its term
		const auto through = loop.sink.last_committed(g);
		last = through;
		std::optional<CheckpointPublished> published;
		check(loop.settle(loop.driver->checkpoint(g, 1 << 20, Capture{std::string(5000, 'x'), 0, through, s ? s->term : 0}), published, error) && !error && published, "the checkpoint publishes: " + what(error));
		for (int n = 0; n < 3; ++n) { auto placed = place(loop, g, "tail" + std::to_string(n)); if (placed) { last = placed->index; } }
		check(published && published->through < last && loop.driver->state(g)->last == last, "the tail lies above the checkpoint");
	}
	{
		Loop loop(disk);
		recover(loop);
		auto s = loop.driver->state(g);
		check(s && s->last == last, "recovered from a checkpoint plus a tail, last is the tail's end: " + std::to_string(s ? s->last : 0) + " of " + std::to_string(last));
		auto placed = place(loop, g, "more");
		check(placed && loop.driver->state(g)->last == placed->index, "last advances after appends on the recovered log");
	}
	{  // an accepted proposal whose record waits in a held turn: the log end moves, the commit index does not
		Loop loop(disk, true);
		recover(loop);
		loop.release(); loop.apply(g);
		const auto before = *loop.driver->state(g);
		auto call = loop.start(loop.driver->propose(g, "staged"));
		check(!call->done, "the record waits in a held turn");
		const auto during = *loop.driver->state(g);
		check(during.last == before.last + 2 && during.committed == before.committed, "last counts the staged entries (the lazy no-op and the command), committed does not: " + std::to_string(during.last) + " / " + std::to_string(during.committed));
		loop.release();
		check(call->done && !call->error && loop.driver->state(g)->last == during.last, "and last stays once it is written");
	}
}

// recover's gate (docs/DRIVER.md, Recover gate): a log that retains none of `accept` is refused
// before Start, by value: the refusal names the recovered base, last and membership, and nothing
// that changes consensus state ran, so every retry recovers the same log.
namespace gate {
std::exception_ptr recover(Loop& loop, GroupId g, std::vector<LogBoundary> accept, std::optional<std::string> closed = std::nullopt, GroupOptions o = options({1})) {
	loop.current = g;
	loop.driver->open(g, std::move(o));
	std::exception_ptr error;
	check(loop.settle(loop.driver->recover(g, [](j::ArtifactReader&) {}, std::move(closed), std::move(accept)), error), "the gated recover completes");
	return error;
}
void close(Loop& loop, GroupId g) {
	std::exception_ptr error;
	check(loop.settle(loop.driver->close(g), error) && !error && !loop.driver->state(g), "the row closes: " + what(error));
}
std::optional<recover_refused> refusal(std::exception_ptr error) {
	if (!error) { return std::nullopt; }
	try { std::rethrow_exception(error); } catch (const recover_refused& r) { return r; } catch (...) {}
	return std::nullopt;
}
std::string reason(LogBoundary base, Index last) {
	return "consensus: the recovered log retains no accepted boundary: base (" + std::to_string(base.index) + ", term " + std::to_string(base.term) + "), last " + std::to_string(last);
}
// Every file under the host's directory, by path, with its bytes.
void files(const fl::filesystem& disk, const std::string& directory, std::map<std::string, std::string>& out) {
	for (const auto& name : disk.list(directory)) {
		const auto path = directory + "/" + name;
		bool directory = true;
		try { disk.list(path); } catch (const std::exception&) { directory = false; }
		if (directory) { files(disk, path, out); } else { out[path] = std::string(disk.view(path)); }
	}
}
std::map<std::string, std::string> files(const fl::filesystem& disk) { std::map<std::string, std::string> out; files(disk, "host", out); return out; }
// Each committed entry's term, by index, as the Sink heard them.
std::map<Index, Term> terms(const Sink& sink, GroupId g) {
	std::map<Index, Term> out;
	for (const auto& [id, c] : sink.committed) { if (id == g) { for (const auto& e : c.entries) { out[e.index] = e.term; } } }
	return out;
}
// A refused attempt: the refusal by value, and the fenced row's recovered term.
void refused(Loop& loop, GroupId g, std::exception_ptr error, LogBoundary base, Index last, Term term, const std::string& when) {
	auto r = refusal(error);
	check(r.has_value(), when + ": fails with recover_refused: " + what(error));
	if (!r) { return; }
	check(r->base == base && r->last == last, when + ": names base (" + std::to_string(r->base.index) + ", " + std::to_string(r->base.term) + "), last " + std::to_string(r->last));
	check(std::string(r->what()) == reason(base, last), when + ": the reason's text: " + r->what());
	check(r->membership.members.size() == 1 && r->membership.members[0].node == 1, when + ": names the recovered membership");
	auto s = loop.driver->state(g);
	check(s && s->term == term && s->last == last && s->role != Role::Leader, when + ": the row holds the recovered term, unled: term " + std::to_string(s ? s->term : 0));
	auto again = loop.start(loop.driver->propose(g, "x"));
	loop.release();
	check(again->done && is<fenced>(again->error) && what(again->error) == reason(base, last), when + ": a later call on the row fails fenced with the reason: " + what(again->error));
}
}  // namespace gate

// A1: a lone voter recovered from the turn log, refused at the gate three times (each a process
// restart): it persists no term and appends no NoOp, each refusal names the same base and last,
// and the host's files stay byte-equal to those of a restart that opens no group. Accepted at its last entry, it then starts and replays
// every entry with its original term.
void recover_gate_lone() {
	constexpr GroupId g = 141;
	fl::filesystem disk;
	Index last = 0; Term term = 0;
	std::map<Index, Term> before;
	{
		Loop loop(disk);
		loop.lone(g);
		std::exception_ptr error; std::optional<Placement> placed;
		for (const char* c : {"a", "b", "c"}) { check(loop.settle(loop.driver->propose(g, c), placed, error) && placed, "placed"); }
		loop.apply(g);
		last = loop.driver->state(g)->last; term = loop.driver->state(g)->term;
		before = gate::terms(loop.sink, g);
		check(last == 4 && term == 1 && before.size() == 4, "the lone voter's log: a no-op and three commands at term 1");
	}
	for (int attempt = 1; attempt <= 3; ++attempt) {
		const auto when = "refused attempt " + std::to_string(attempt);
		// The control: the same host restarted with no group opened (each start begins a turn log segment).
		auto control = disk.snapshot();
		{ Loop idle(control); }
		const auto bytes = gate::files(control);
		{
			Loop loop(disk);
			auto error = gate::recover(loop, g, {LogBoundary{last + Index(attempt), term}});
			gate::refused(loop, g, error, {0, 0}, last, term, when);
			check(loop.sink.committed.empty() && loop.sink.sent.empty() && loop.sink.roles.empty(), when + ": the Sink hears nothing");
			gate::close(loop, g);
		}
		check(gate::files(disk) == bytes, when + ": the turn log and the host's table stay byte-equal to an idle restart's");
	}
	Loop loop(disk);
	auto error = gate::recover(loop, g, {LogBoundary{last, term}});
	check(!error, "accepted at its last entry, it starts: " + what(error));
	loop.apply(g);
	auto s = loop.driver->state(g);
	check(s && s->role == Role::Leader && s->term == term + 1 && s->last == last, "and leads the next term lazily, its log the recovered one");
	auto after = gate::terms(loop.sink, g);
	after.erase(last + 1);
	check(after == before, "every recovered entry replays with its original term");
}

// A1: a closed lone voter (its closed record kept) refused three times in the live host: each
// refusal names the same base and last at the same term; accepted at its base, the closed
// record still matches and resumes its term with no election.
void recover_gate_closed() {
	constexpr GroupId g = 142;
	fl::filesystem disk; Loop loop(disk);
	loop.lone(g);
	std::exception_ptr error; std::optional<Placement> placed;
	for (const char* c : {"a", "b"}) { check(loop.settle(loop.driver->propose(g, c), placed, error) && placed, "placed"); }
	loop.apply(g);
	std::optional<CheckpointPublished> published;
	check(loop.settle(loop.driver->checkpoint(g, 1 << 20, Capture{"ab", 0, placed->index, placed->term}), published, error) && published, "the checkpoint publishes: " + what(error));
	auto closed = loop.driver->closed_state(g);
	const auto s0 = *loop.driver->state(g);
	check(closed.has_value() && s0.last == placed->index, "a closed state at the checkpoint");
	gate::close(loop, g);
	check(loop.host->status(g) == j::GroupStatus::closed, "closed into the host's table");
	const LogBoundary base{placed->index, placed->term};
	for (int attempt = 1; attempt <= 3; ++attempt) {
		const auto when = "closed, refused attempt " + std::to_string(attempt);
		error = gate::recover(loop, g, {LogBoundary{base.index + 1, base.term}, LogBoundary{base.index - 1, base.term}}, closed);
		gate::refused(loop, g, error, base, s0.last, s0.term, when);
		gate::close(loop, g);
	}
	error = gate::recover(loop, g, {base}, closed);
	check(!error, "accepted at its base, it starts: " + what(error));
	auto s = loop.driver->state(g);
	check(s && s->role == Role::Leader && s->term == s0.term && s->last == s0.last, "and the closed record resumes its term with no election: term " + std::to_string(s ? s->term : 0) + ", last " + std::to_string(s ? s->last : 0));
}

// A1: a follower refused at the gate grants no vote: a vote request it would grant waits in its
// inbox through the refused recover; no answer goes out and its term stays.
void recover_gate_follower() {
	constexpr GroupId g = 143;
	fl::filesystem disk;
	auto follower = [] { return options({1, 2, 3}, 2); };
	{
		Loop loop(disk);
		loop.current = g;
		loop.driver->open(g, follower());
		std::exception_ptr error;
		check(loop.settle(loop.driver->create(g, j::Identity{'V', 'F'}), error) && !error, "create");
		loop.driver->receive(g, Receive{1, AppendRequest{1, 1, 0, 0, 0, 0, {Entry{1, 1, EntryKind::Command, "x"}, Entry{2, 1, EntryKind::Command, "y"}}}});
		loop.release();
		auto s = loop.driver->state(g);
		check(s && s->role == Role::Follower && s->term == 1 && s->last == 2, "a follower of leader 1 holds two entries at term 1");
	}
	auto granted = [](const Sink& sink) {
		for (const auto& [id, send] : sink.sent) { if (auto v = std::get_if<VoteResponse>(&send.message); v && v->granted) { return true; } }
		return false;
	};
	{
		Loop loop(disk);
		loop.current = g;
		loop.driver->open(g, follower());
		loop.driver->receive(g, Receive{3, VoteRequest{5, 2, 1}});
		std::exception_ptr error;
		check(loop.settle(loop.driver->recover(g, [](j::ArtifactReader&) {}, std::nullopt, std::vector<LogBoundary>{{3, 1}}), error), "the gated recover completes");
		auto r = gate::refusal(error);
		check(r && r->last == 2 && r->base == LogBoundary{0, 0}, "the follower is refused: " + what(error));
		check(!granted(loop.sink) && loop.sink.sent.empty(), "and answers no vote");
		gate::close(loop, g);
	}
	Loop loop(disk);
	auto error = gate::recover(loop, g, {LogBoundary{2, 1}}, std::nullopt, follower());
	auto s = loop.driver->state(g);
	check(!error && s && s->term == 1 && s->last == 2, "accepted, it recovers term 1 and the same log: no vote persisted: term " + std::to_string(s ? s->term : 0));
}

// A1: a boundary at the base, one inside the log, any one of several, and an empty `accept` each
// start; below the base, past the last and another term are refused, naming base and last.
void recover_gate_accepts() {
	constexpr GroupId g = 144;
	fl::filesystem disk;
	LogBoundary base;
	{
		Loop loop(disk);
		loop.lone(g);
		std::exception_ptr error; std::optional<Placement> placed;
		for (const char* c : {"a", "b", "c"}) { check(loop.settle(loop.driver->propose(g, c), placed, error) && placed, "placed"); }
		loop.apply(g);
		std::optional<CheckpointPublished> published;
		check(loop.settle(loop.driver->checkpoint(g, 1 << 20, Capture{"abc", 0, placed->index, placed->term}), published, error) && published, "the checkpoint publishes");
		base = {placed->index, placed->term};
		for (const char* c : {"d", "e"}) { check(loop.settle(loop.driver->propose(g, c), placed, error) && placed, "placed"); }
		loop.apply(g);
	}
	check(base == LogBoundary{4, 1}, "the checkpoint's base (4, term 1)");
	Index last = 6; Term term = 1;
	auto starts = [&](std::vector<LogBoundary> accept, const std::string& when) {
		Loop loop(disk);
		auto error = gate::recover(loop, g, std::move(accept));
		auto s = loop.driver->state(g);
		check(!error && s && s->role == Role::Leader && s->term == term + 1 && s->last == last, when + ": starts and leads lazily: " + what(error));
		if (s) { last = s->last; term = s->term; }
	};
	auto refuses = [&](std::vector<LogBoundary> accept, const std::string& when) {
		Loop loop(disk);
		auto error = gate::recover(loop, g, std::move(accept));
		gate::refused(loop, g, error, base, last, term, when);
		gate::close(loop, g);
	};
	refuses({{base.index - 1, base.term}}, "below the base");
	refuses({{last + 1, term}}, "past the last");
	refuses({{5, 2}}, "another term at an entry it holds");
	starts({base}, "at the base");
	starts({{5, 1}}, "inside the log");
	starts({{last + 9, term}, {5, 1}}, "one of several");
	starts({}, "an empty accept");
	{
		Loop loop(disk);
		loop.current = g + 1;
		loop.driver->open(g + 1, options({1}));
		std::exception_ptr error;
		check(loop.settle(loop.driver->create(g + 1, j::Identity{'G', 'Z'}), error) && !error, "create");
	}
	Loop loop(disk);
	auto error = gate::recover(loop, g + 1, {LogBoundary{0, 0}});
	check(!error, "(0, 0) starts a log whose base is 0: " + what(error));
}

// The host's write-version knob through the Driver (hello.md, "The write-version knob"): it reaches
// a group open when it is set and one opened after. At 1 a membership carrying limits is refused as
// invalid, nothing written, and a learner's Configuration entry is RFTM1; at 2 the limits apply as RFTM2.
void write_version_knob() {
	constexpr GroupId open = 31, later = 32;
	fl::filesystem disk; Loop loop(disk);
	loop.lone(open);
	loop.driver->write_version(1);
	loop.lone(later);
	auto last_configuration = [&](GroupId g) {
		std::string last;
		for (const auto& [id, committed] : loop.sink.committed) {
			for (const auto& e : committed.entries) { if (id == g && e.kind == EntryKind::Configuration) { last = e.payload; } }
		}
		return last;
	};
	auto rftm = [](const std::string& payload, char version) { return payload.substr(0, 4) == "RFTM" && payload.substr(4, 8) == std::string(1, version) + std::string(7, '\0'); };
	auto change = [&](GroupId g, const Membership& next, std::exception_ptr& error) {
		std::optional<Placement> placed;
		const bool done = loop.settle(loop.driver->change_membership(g, next), placed, error) && placed;
		loop.apply(g);  // the Sink hears each committed range once the one before is applied
		return done;
	};
	auto refused = [](std::exception_ptr error) {
		try { if (error) { std::rethrow_exception(error); } } catch (const rejected& r) { return r.reason == RejectReason::InvalidMembership; } catch (...) {}
		return false;
	};
	for (GroupId g : {open, later}) {
		const std::string how = g == open ? "a group open when the knob is set" : "a group opened after";
		std::exception_ptr error;
		Membership limited = loop.driver->state(g)->membership; limited.limits = limits();
		check(!change(g, limited, error) && refused(error) && last_configuration(g).empty(), how + ": at knob 1 a membership carrying limits is refused as invalid: " + what(error));
		Membership learner = loop.driver->state(g)->membership; learner.members.push_back({learner.next_incarnation, 9, MemberRole::Learner}); ++learner.next_incarnation;
		check(change(g, learner, error) && !error && rftm(last_configuration(g), '\1') && loop.driver->state(g)->membership == learner, how + ": a learner's Configuration entry is RFTM1: " + what(error));
	}
	loop.driver->write_version(2);
	for (GroupId g : {open, later}) {
		const std::string how = g == open ? "the group open first" : "the group opened after";
		std::exception_ptr error;
		Membership limited = loop.driver->state(g)->membership; limited.limits = limits();
		check(change(g, limited, error) && !error && rftm(last_configuration(g), '\2') && loop.driver->state(g)->membership == limited, how + ": at knob 2 the limits are written as RFTM2 and apply: " + what(error));
	}
}

const std::map<std::string, void (*)()> cases{
	{"flow_reaches_core", &flow_reaches_core},
	{"fence_tells_peers", &fence_tells_peers},
	{"leader_gone", &leader_gone},
	{"lone_voter", &lone_voter},
	{"lease_refused", &lease_refused},
	{"rows", &rows},
	{"lazy_change_lost", &lazy_change_lost},
	{"checkpoints", &checkpoints},
	{"group_last", &group_last},
	{"checkpoint_keeps_acknowledged", &checkpoint_keeps_acknowledged},
	{"close", &close_rows},
	{"fence", &fence_and_shutdown},
	{"sink_throws", &sink_throws},
	{"truncated_promotion", &truncated_promotion},
	{"committed_membership", &committed_membership},
	{"committed_membership_lone", &committed_membership_lone},
	{"witness_promotion", &witness_promotion},
	{"witness_removal", &witness_removal},
	{"witness_removal_restart", &witness_removal_restart},
	{"entry_wake_threads", &entry_wake_threads},
	{"recover_gate_lone", &recover_gate_lone},
	{"recover_gate_closed", &recover_gate_closed},
	{"recover_gate_follower", &recover_gate_follower},
	{"recover_gate_accepts", &recover_gate_accepts},
	{"write_version_knob", &write_version_knob},
};

}  // namespace

int main(int argc, char** argv) {
	if (argc > 1) {
		auto found = cases.find(argv[1]);
		if (found == cases.end()) { std::cerr << "unknown case " << argv[1] << '\n'; return 2; }
		std::cerr << "case " << argv[1] << '\n';
		found->second();
	} else {
		for (const auto& [name, run] : cases) { std::cerr << "case " << name << '\n'; run(); }
	}
	std::cout << checks << " driver checks, " << failures << " failures\n";
	return failures ? 1 : 0;
}

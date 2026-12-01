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

// Pipelined proposals (docs/DRIVER.md): a driver group at depth N (GroupOptions::scheduling.flow
// .pipeline) keeps up to N proposals accepted and not yet placed, the staged ones persisted with
// the leader's next batch. On an inline_scheduler with every turn held, each case completes one
// IO primitive at a time and checks the bound after each.
//   driver_pipeline_test [lone|three|waits|depth_one|staged|frame_cap]  the cases (none: all)
//   driver_pipeline_test bench DIR DEPTH SECONDS BYTES PROPOSERS
//     three nodes on loop threads over real files (fdatasync), one group; commits per second
//     at the leader with PROPOSERS callers each proposing and awaiting its commit in turn.
#include "consensus/driver.h"
#include "faultlab/faultfs.h"
#if defined(CONSENSUS_PIPELINE_BENCH)
#include "completion/asio_completion.h"
#include "completion/native_completion.h"
#include "completion/posix.h"
#include <sys/stat.h>
#endif

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <future>
#include <iostream>
#include <map>
#include <set>
#include <string>
#include <system_error>
#include <thread>
#include <vector>

using namespace kronuz::consensus;
namespace j = kronuz::journal;
namespace fl = kronuz::faultlab;

namespace {

// The bench build compiles the bench alone, so it builds against the before arm's include/ too.
#if !defined(CONSENSUS_PIPELINE_BENCH)
int checks = 0, failures = 0;
void check(bool value, const std::string& what) {
	++checks;
	if (!value) { ++failures; if (failures < 40) { std::cerr << "FAIL: " << what << '\n'; } }
}

std::shared_ptr<j::IO> host_io(fl::filesystem& disk) {
	const auto names = disk.list();
	if (std::find(names.begin(), names.end(), "host") == names.end()) { disk.make_directory("host"); }
	return std::make_shared<fl::io>(disk, "host");
}

constexpr Timing compact{20, 40, 100, 200, 60000};
const j::TurnLogOptions turn_options{8 << 20, 4096, 1, 4, 1 << 20};
const j::AdmissionLimits admission{{256u << 20, 8192}, {256 * 1024, 3}, {64u << 20, 4}, 32, 3};
const j::Identity host_identity{'H', 'O', 'S', 'T'};

GroupOptions options(std::vector<NodeId> voters, std::uint32_t depth) {
	GroupOptions o;
	o.configuration.local = 1; o.configuration.voters = std::move(voters);
	o.configuration.cluster[0] = 'C'; o.configuration.configuration[0] = 'P';
	o.admission = admission; o.timing = compact; o.scheduling = WorkerLimits{64, 128};  // a burst above the deepest depth
	o.limits.command_bytes = 4096; o.limits.rpc_bytes = 64 << 10; o.limits.log_bytes = 16 << 20; o.limits.log_entries = 4096; o.limits.rpc_entries = 64;
	o.scheduling.flow = Flow{depth, std::uint64_t{4} << 20, 0};
	return o;
}

struct Sink {
	std::vector<std::pair<GroupId, Send>> sent;
	std::vector<std::pair<GroupId, Committed>> committed;
	void operator()(GroupId g, Send n) { sent.emplace_back(g, std::move(n)); }
	void operator()(GroupId g, Committed n) { committed.emplace_back(g, std::move(n)); }
	void operator()(GroupId, RoleChanged) {}
	void operator()(GroupId, SendTransfer) {}
	void operator()(GroupId, ValidateImage) {}
	void operator()(GroupId, ActivateImage) {}
	void operator()(GroupId, CheckpointPublished) {}
	void operator()(GroupId, RepairCompleted) {}
	void operator()(GroupId, Fenced) {}
	void operator()(GroupId, SnapshotNeeded) {}
	void operator()(GroupId, SnapshotTransmit) {}
	void operator()(GroupId, SnapshotReleased) {}
	Index last_committed(GroupId g) const {
		Index last = 0;
		for (const auto& [id, c] : committed) { if (id == g && !c.entries.empty()) { last = std::max(last, c.entries.back().index); } }
		return last;
	}
};
static_assert(sink<Sink>);

// One host and one loop on an inline_scheduler, every turn held until the case completes it.
struct Loop {
	fl::filesystem disk;
	task::inline_scheduler scheduler;
	j::InlineCompletion inline_io;
	j::HeldCompletion held;
	std::unique_ptr<j::Host> host;
	Sink sink;
	std::unique_ptr<Driver<Sink>> driver;
	task::cancel_source stop;
	explicit Loop() {
		host = std::make_unique<j::Host>(host_io(disk), host_identity, j::HostOptions{1, turn_options});
		driver = std::make_unique<Driver<Sink>>(Seams{task::scheduler_ref::of(scheduler), j::completion_ref::of(inline_io), *host, 0, 7}, sink);
		auto ref = task::scheduler_ref::of(scheduler);
		task::spawn(ref, host->driver(0).run(j::completion_ref::of(held), stop.token()), [](std::exception_ptr) {});
		task::spawn(ref, driver->run(stop.token()), [](std::exception_ptr) {});
		run();
	}
	~Loop() {
		stop.request(task::cancel_reason::shutdown);
		release();
		driver.reset(); host.reset();
	}
	void run() {
		std::size_t budget = 1'000'000;
		scheduler.run_until([&] { return --budget == 0; });
		if (!budget) { check(false, "the loop spins"); std::exit(1); }
	}
	void release() {
		run();
		for (int n = 0; held.held(); ++n) {
			if (n == 100000) { check(false, "held IO never runs out"); std::exit(1); }
			held.complete(held.tickets().front()); run();
		}
	}
	// Completes the oldest held primitive; false when none is held.
	bool complete_one() {
		run();
		if (!held.held()) { return false; }
		held.complete(held.tickets().front()); run();
		return true;
	}
	void apply(GroupId g) {
		for (Index done = 0;;) {
			auto last = sink.last_committed(g);
			if (last <= done) { return; }
			driver->applied(g, Applied{last}); done = last;
			run();
		}
	}
	// The group's Core, white-box (built with -fno-access-control).
	const Core& core(GroupId g) { return *driver->groups_.at(g)->worker->core_; }
	std::uint64_t batches(GroupId g) { return driver->groups_.at(g)->worker->storage_frontier().sequence; }
};

struct Proposal {
	bool done = false;
	std::exception_ptr error;
	Placement placed;
};
std::shared_ptr<Proposal> propose(Loop& loop, GroupId g, std::string command) {
	auto state = std::make_shared<Proposal>();
	auto call = [](Driver<Sink>* d, GroupId g, std::string command, std::shared_ptr<Proposal> state) -> task::task<void> {
		try { state->placed = co_await d->propose(g, std::move(command)); } catch (...) { state->error = std::current_exception(); }
		state->done = true;
	};
	task::spawn(task::scheduler_ref::of(loop.scheduler), call(loop.driver.get(), g, std::move(command), state), [](std::exception_ptr) {});
	return state;
}

// Answers every vote and append to the leader at once; the replies wait in the leader's inbox
// while it persists, as a real peer's would.
struct Peers {
	Loop& loop; GroupId g; std::size_t seen = 0;
	bool answer() {
		const auto from = seen; seen = loop.sink.sent.size();
		for (auto i = from; i < seen; ++i) {
			const auto& send = loop.sink.sent[i].second;
			std::optional<Message> reply;
			if (auto r = std::get_if<PreVoteRequest>(&send.message)) { reply = PreVoteResponse{r->term - 1, r->term, true}; }
			else if (auto r = std::get_if<VoteRequest>(&send.message)) { reply = VoteResponse{r->term, true}; }
			else if (auto r = std::get_if<AppendRequest>(&send.message)) {
				const Index through = r->previous + r->entries.size();
				reply = AppendResponse{r->term, r->rpc, true, through, through + 1, r->read_probe};
			}
			if (reply) { loop.driver->receive(g, Receive{send.peer, std::move(*reply)}); }
		}
		loop.run();
		return from != seen;
	}
	void lead() {
		for (int n = 0; n < 1000; ++n) {
			loop.release(); while (answer()) { loop.release(); }
			loop.apply(g);
			auto s = loop.driver->state(g);
			if (s && s->role == Role::Leader && s->committed >= 1) { return; }
			loop.scheduler.advance(1'000'000); loop.run();
		}
		check(false, "the group leads");
	}
};

// Proposes `count` commands at once, then completes the held IO one primitive at a time
// (answering the peers between, when there are any). After every step: no more than `depth`
// proposals in flight, and no more than `depth` placed by one step. Returns the most in flight.
std::size_t drive(Loop& loop, GroupId g, std::uint32_t depth, std::size_t count, Peers* peers, const std::string& when) {
	std::vector<std::shared_ptr<Proposal>> calls;
	for (std::size_t i = 0; i < count; ++i) { calls.push_back(propose(loop, g, when + "-" + std::to_string(i))); }
	std::size_t most = 0, placed = 0, steps = 0, widest = 0;
	for (;;) {
		const auto in_flight = loop.core(g).proposals_in_flight();
		most = std::max(most, in_flight);
		check(in_flight <= depth, when + ": " + std::to_string(in_flight) + " proposals in flight at depth " + std::to_string(depth));
		std::size_t now = 0;
		for (const auto& c : calls) { now += c->done; }
		check(now - placed <= depth, when + ": " + std::to_string(now - placed) + " placed by one step at depth " + std::to_string(depth));
		widest = std::max(widest, now - placed); placed = now;
		if (placed == count) { break; }
		bool moved = loop.complete_one();
		if (peers) { moved |= peers->answer(); }
		loop.apply(g);
		if (!moved) { loop.scheduler.advance(1'000'000); loop.run(); }
		if (++steps == 100000) { check(false, when + ": the proposals never all complete"); break; }
	}
	std::set<Index> indices;
	for (const auto& c : calls) {
		check(c->done && !c->error, when + ": every proposal is placed");
		indices.insert(c->placed.index);
	}
	check(indices.size() == count && *indices.rbegin() - *indices.begin() + 1 == count, when + ": at consecutive indices, each once");
	loop.release(); if (peers) { while (peers->answer()) { loop.release(); } }
	loop.apply(g);
	auto s = loop.driver->state(g);
	check(s && s->committed >= *indices.rbegin() && loop.sink.last_committed(g) >= *indices.rbegin(), when + ": every one commits");
	if (depth > 1) { check(widest > 1, when + ": a step places more than one proposal, not " + std::to_string(widest)); }
	return most;
}

// A lone voter at depth 1, 4 and 16: the first proposal persists alone, the next depth - 1 join
// the batch behind it, and the rest wait in the Driver; at depth 1 none waits in Core.
void lone() {
	for (std::uint32_t depth : {1u, 4u, 16u}) {
		const std::string when = "lone depth " + std::to_string(depth);
		constexpr GroupId g = 5;
		Loop loop;
		loop.driver->open(g, options({1}, depth));
		auto created = [](Driver<Sink>* d, GroupId g) -> task::task<void> { co_await d->create(g, j::Identity{'P', 'L'}); };
		task::spawn(task::scheduler_ref::of(loop.scheduler), created(loop.driver.get(), g), [](std::exception_ptr) {});
		loop.release(); loop.apply(g);
		const auto before = loop.batches(g);
		const auto count = std::size_t{4} * depth + 3;
		check(drive(loop, g, depth, count, nullptr, when) == depth, when + ": the pipeline fills to its depth");
		const auto batches = loop.batches(g) - before;
		// Depth 1: each proposal its batch, and a commit batch each. Deeper: fewer batches than proposals.
		if (depth == 1) { check(batches >= count, when + ": a batch per proposal, " + std::to_string(batches)); }
		else { check(batches < count, when + ": " + std::to_string(batches) + " batches carry " + std::to_string(count) + " proposals"); }
	}
}

// A three-voter leader at depth 1, 4 and 16 whose peers answer at once: the answers wait while
// the leader persists, and each answer that advances the commit persists the commit index
// with the staged proposals in one batch.
void three() {
	for (std::uint32_t depth : {1u, 4u, 16u}) {
		const std::string when = "three depth " + std::to_string(depth);
		constexpr GroupId g = 6;
		Loop loop;
		loop.driver->open(g, options({1, 2, 3}, depth));
		auto created = [](Driver<Sink>* d, GroupId g) -> task::task<void> { co_await d->create(g, j::Identity{'P', 'T'}); };
		task::spawn(task::scheduler_ref::of(loop.scheduler), created(loop.driver.get(), g), [](std::exception_ptr) {});
		Peers peers{loop, g};
		peers.lead();
		const auto before = loop.batches(g);
		const auto count = std::size_t{4} * depth + 3;
		check(drive(loop, g, depth, count, &peers, when) == depth, when + ": the pipeline fills to its depth");
		const auto batches = loop.batches(g) - before;
		if (depth > 1) { check(batches < count, when + ": " + std::to_string(batches) + " batches carry " + std::to_string(count) + " proposals"); }
	}
}

// While a persistence is out, Core takes only a proposal its batch would place; any other waits
// in the Driver as before pipelining. A candidate persisting its vote takes none; on a busy
// leader, a follower's role, a transfer and an oversized command each refuse it.
void waits() {
	constexpr GroupId g = 7;
	{
		Loop loop;
		loop.driver->open(g, options({1, 2, 3}, 4));
		auto created = [](Driver<Sink>* d, GroupId g) -> task::task<void> { co_await d->create(g, j::Identity{'P', 'W'}); };
		task::spawn(task::scheduler_ref::of(loop.scheduler), created(loop.driver.get(), g), [](std::exception_ptr) {});
		Peers peers{loop, g};
		loop.release();
		const Core* core = nullptr;
		for (int n = 0; n < 1000 && !(core && core->busy() && core->role_ == Role::Candidate); ++n) {
			if (!peers.answer()) { loop.scheduler.advance(1'000'000); loop.run(); }
			core = loop.driver->groups_.count(g) && loop.driver->groups_.at(g)->worker->core_ ? &loop.core(g) : nullptr;
		}
		check(core && core->busy() && core->role_ == Role::Candidate, "waits: a candidate persists its vote");
		auto call = propose(loop, g, "early");
		loop.run();
		check(core && !core->takes(16) && !call->done, "waits: a busy candidate takes no proposal; it waits in the Driver");
		peers.lead();
		check(call->done, "waits: the waiting proposal is answered once the vote persists");
	}
	Loop loop;
	loop.driver->open(g, options({1, 2, 3}, 4));
	auto created = [](Driver<Sink>* d, GroupId g) -> task::task<void> { co_await d->create(g, j::Identity{'P', 'B'}); };
	task::spawn(task::scheduler_ref::of(loop.scheduler), created(loop.driver.get(), g), [](std::exception_ptr) {});
	Peers peers{loop, g};
	peers.lead();
	auto call = propose(loop, g, "held");
	loop.run();
	auto& core = const_cast<Core&>(loop.core(g));
	check(core.busy() && core.role_ == Role::Leader && core.takes(16), "waits: a busy leader takes a proposal");
	core.role_ = Role::Follower;
	check(!core.takes(16), "waits: a busy follower takes none");
	core.role_ = Role::Leader;
	core.transfer_ = std::make_unique<Core::Transfer>(Core::Transfer{2, 1, 0});
	check(!core.takes(16), "waits: a busy leader transferring takes none");
	core.transfer_.reset();
	check(!core.takes(4097), "waits: a busy leader takes no command above command_bytes");
	check(core.takes(16), "waits: and takes one within it");
	loop.release(); while (peers.answer()) { loop.release(); }
	loop.apply(g);
	check(call->done && !call->error, "waits: the held proposal is placed");
}

// Depth 1 is the behavior before pipelining (lead ruling): Core stages nothing, and a proposal
// that arrives while the commit index persists waits for it, then persists alone. A lone voter
// pays two barriers per proposal however many arrive at once, as on main (driver_close's
// reopen_barriers pins the same for a reopen).
void depth_one() {
	constexpr GroupId g = 8;
	Loop loop;
	loop.driver->open(g, options({1}, 1));
	auto created = [](Driver<Sink>* d, GroupId g) -> task::task<void> { co_await d->create(g, j::Identity{'P', '1'}); };
	task::spawn(task::scheduler_ref::of(loop.scheduler), created(loop.driver.get(), g), [](std::exception_ptr) {});
	loop.release(); loop.apply(g);
	auto& log = loop.host->driver(0).log();
	for (std::size_t count : {1u, 2u, 4u}) {
		const std::string when = "depth one, " + std::to_string(count) + " at once";
		const auto before = log.stats().barriers;
		std::vector<std::shared_ptr<Proposal>> calls;
		for (std::size_t i = 0; i < count; ++i) { calls.push_back(propose(loop, g, when + "-" + std::to_string(i))); }
		std::size_t most = 0;
		for (int n = 0; n < 100000; ++n) {
			most = std::max(most, loop.core(g).staged());
			if (!loop.complete_one()) { break; }
			loop.apply(g);
		}
		loop.apply(g);
		bool placed = true;
		for (const auto& c : calls) { placed &= c->done && !c->error; }
		check(placed, when + ": every proposal is placed");
		check(most == 0, when + ": Core stages none, not " + std::to_string(most));
		const auto barriers = log.stats().barriers - before;
		check(barriers == 2 * count, when + ": " + std::to_string(2 * count) + " barriers, not " + std::to_string(barriers));
	}
}

// A busy leader stages commands up to one append frame (Flow::frame_bytes, else the 64 KiB
// pacing floor), so each batch reaches a peer in one append: two half-frame commands stage at
// depth 16 and a third waits in the Driver; every one is placed once the batch completes.
void frame_cap() {
	for (std::size_t frame : {std::size_t{0}, std::size_t{16} << 10}) {
		const std::size_t cap = frame ? frame : std::size_t{64} << 10;
		const std::string when = "frame cap " + std::to_string(cap);
		constexpr GroupId g = 9;
		Loop loop;
		auto o = options({1, 2, 3}, 16);
		o.limits.command_bytes = 32 << 10; o.scheduling.flow.frame_bytes = frame;
		loop.driver->open(g, std::move(o));
		auto created = [](Driver<Sink>* d, GroupId g) -> task::task<void> { co_await d->create(g, j::Identity{'P', 'F'}); };
		task::spawn(task::scheduler_ref::of(loop.scheduler), created(loop.driver.get(), g), [](std::exception_ptr) {});
		Peers peers{loop, g};
		peers.lead();
		std::vector<std::shared_ptr<Proposal>> calls;
		calls.push_back(propose(loop, g, std::string(100, 'a')));
		for (char c : {'b', 'c', 'd'}) { calls.push_back(propose(loop, g, std::string(cap / 2, c))); }
		loop.run();
		const auto& core = loop.core(g);
		check(core.busy() && core.staged() == 2 && core.staged_bytes() == cap, when + ": two half-frame commands stage behind the batch, not " + std::to_string(core.staged()));
		check(!core.takes(1), when + ": a full frame takes no more");
		loop.release(); while (peers.answer()) { loop.release(); }
		loop.apply(g);
		bool placed = true;
		for (const auto& c : calls) { placed &= c->done && !c->error; }
		check(placed, when + ": every proposal is placed");
	}
}

// Proposals staged behind a persisting batch at depth 4 when the group stops leading: a
// step-down refuses the staged ones NotLeader, and none is ever logged or committed; a lost
// quorum and a close place them all; a storage fault fails them all. Every call completes once.
namespace staged_ends {

struct Outcome { std::size_t placed = 0, not_leader = 0, other = 0, pending = 0; };

bool logged(const Core& core, const std::string& command) {
	for (Index i = core.base_index_ + 1; i <= core.last_index(); ++i) {
		const auto& e = core.log_entry(i);
		if (std::string(e.payload.begin(), e.payload.end()) == command) { return true; }
	}
	return false;
}
bool committed(const Sink& sink, GroupId g, const std::string& command) {
	for (const auto& [id, c] : sink.committed) {
		if (id != g) { continue; }
		for (const auto& e : c.entries) { if (std::string(e.payload.begin(), e.payload.end()) == command) { return true; } }
	}
	return false;
}

Outcome judge(Loop& loop, GroupId g, const std::vector<std::shared_ptr<Proposal>>& calls, const std::vector<std::string>& commands, const std::string& when, bool core_alive) {
	Outcome o;
	std::set<Index> indices;
	for (std::size_t i = 0; i < calls.size(); ++i) {
		const auto& c = calls[i];
		if (!c->done) { ++o.pending; check(false, when + ": " + commands[i] + " never completes"); continue; }
		if (!c->error) {
			++o.placed;
			check(indices.insert(c->placed.index).second, when + ": two placements at one index");
			if (core_alive && c->placed.index > loop.core(g).base_index_ && c->placed.index <= loop.core(g).last_index()) {
				const auto& e = loop.core(g).log_entry(c->placed.index);
				check(std::string(e.payload.begin(), e.payload.end()) == commands[i] || e.term != c->placed.term, when + ": " + commands[i] + "'s placement names another command's entry");
			}
			continue;
		}
		try { std::rethrow_exception(c->error); }
		catch (const rejected& r) {
			if (r.reason != RejectReason::NotLeader) { ++o.other; continue; }
			++o.not_leader;
			if (core_alive) { check(!logged(loop.core(g), commands[i]), when + ": " + commands[i] + " refused NotLeader yet logged"); }
			check(!committed(loop.sink, g, commands[i]), when + ": " + commands[i] + " refused NotLeader yet committed");
		} catch (const std::exception&) { ++o.other; }
	}
	return o;
}
void expect(const Outcome& o, std::size_t placed, std::size_t not_leader, std::size_t other, const std::string& when) {
	check(o.placed == placed && o.not_leader == not_leader && o.other == other && o.pending == 0,
		when + ": placed " + std::to_string(o.placed) + ", NotLeader " + std::to_string(o.not_leader) + ", other " + std::to_string(o.other) + ", pending " + std::to_string(o.pending) +
		"; expected " + std::to_string(placed) + ", " + std::to_string(not_leader) + ", " + std::to_string(other) + ", 0");
}
std::vector<std::shared_ptr<Proposal>> stage(Loop& loop, GroupId g, std::size_t count, const std::string& when, std::vector<std::string>& commands) {
	std::vector<std::shared_ptr<Proposal>> calls;
	for (std::size_t i = 0; i < count; ++i) { commands.push_back(when + "-" + std::to_string(i)); calls.push_back(propose(loop, g, commands.back())); }
	loop.run();
	check(loop.core(g).busy() && loop.core(g).staged() == count - 1, when + ": " + std::to_string(count - 1) + " staged behind the persisting batch");
	return calls;
}
void open_three(Loop& loop, GroupId g, Peers& peers) {
	loop.driver->open(g, options({1, 2, 3}, 4));
	auto created = [](Driver<Sink>* d, GroupId g) -> task::task<void> { co_await d->create(g, j::Identity{'S', 'E'}); };
	task::spawn(task::scheduler_ref::of(loop.scheduler), created(loop.driver.get(), g), [](std::exception_ptr) {});
	peers.lead();
}
void idle(Loop& loop, int rounds) { for (int n = 0; n < rounds; ++n) { loop.release(); loop.scheduler.advance(1'000'000); loop.run(); } }

// A higher term arrives with three staged: it waits in the inbox for the batch, then steps down.
void stepdown() {
	constexpr GroupId g = 11;
	Loop loop; Peers peers{loop, g};
	open_three(loop, g, peers);
	std::vector<std::string> commands;
	auto calls = stage(loop, g, 4, "stepdown", commands);
	const auto& core = loop.core(g);
	const Term term = core.hard_.term;
	loop.driver->receive(g, Receive{2, VoteRequest{term + 1, core.last_index() + 100, term, true}});
	idle(loop, 200);
	check(loop.core(g).role_ != Role::Leader && loop.core(g).staged() == 0, "stepdown: the node follows, nothing stays staged");
	expect(judge(loop, g, calls, commands, "stepdown", true), 1, 3, 0, "stepdown");
}
// The peers stop answering with three staged: the batches still persist, so all four place.
void quorum() {
	constexpr GroupId g = 12;
	Loop loop; Peers peers{loop, g};
	open_three(loop, g, peers);
	std::vector<std::string> commands;
	auto calls = stage(loop, g, 4, "quorum", commands);
	idle(loop, 400);
	check(loop.core(g).role_ != Role::Leader && loop.core(g).staged() == 0, "quorum: the leader steps down, nothing stays staged");
	expect(judge(loop, g, calls, commands, "quorum", true), 4, 0, 0, "quorum");
}
// close() with three staged and the first batch's IO held: the close waits for every batch.
void close() {
	constexpr GroupId g = 13;
	Loop loop; Peers peers{loop, g};
	open_three(loop, g, peers);
	std::vector<std::string> commands;
	auto calls = stage(loop, g, 4, "close", commands);
	auto closed = std::make_shared<int>(0);
	auto closing = [](Driver<Sink>* d, GroupId g, std::shared_ptr<int> closed) -> task::task<void> {
		try { co_await d->close(g); *closed = 1; } catch (...) { *closed = 2; }
	};
	task::spawn(task::scheduler_ref::of(loop.scheduler), closing(loop.driver.get(), g, closed), [](std::exception_ptr) {});
	loop.run();
	for (int n = 0; n < 400 && !*closed; ++n) { loop.release(); loop.scheduler.advance(1'000'000); loop.run(); }
	check(*closed == 1, "close: the close completes");
	expect(judge(loop, g, calls, commands, "close", false), 4, 0, 0, "close");
}
// The persisting batch's IO fails with three staged: the group fences and every call fails.
void fence() {
	constexpr GroupId g = 14;
	Loop loop;
	loop.driver->open(g, options({1}, 4));
	auto created = [](Driver<Sink>* d, GroupId g) -> task::task<void> { co_await d->create(g, j::Identity{'S', 'F'}); };
	task::spawn(task::scheduler_ref::of(loop.scheduler), created(loop.driver.get(), g), [](std::exception_ptr) {});
	loop.release(); loop.apply(g);
	std::vector<std::string> commands;
	auto calls = stage(loop, g, 4, "fence", commands);
	check(loop.held.held(), "fence: the batch's IO is held");
	if (loop.held.held()) { loop.held.fail(loop.held.tickets().front(), std::make_exception_ptr(std::system_error(EIO, std::generic_category(), "staged_ends: EIO"))); }
	loop.run();
	idle(loop, 50);
	expect(judge(loop, g, calls, commands, "fence", false), 0, 0, 4, "fence");
}

}  // namespace staged_ends

void staged() { staged_ends::stepdown(); staged_ends::quorum(); staged_ends::close(); staged_ends::fence(); }

#else
namespace bench {

using Clock = std::chrono::steady_clock;
struct Node;
struct Cluster { std::vector<std::unique_ptr<Node>> nodes; };
constexpr GroupId group = 1;

struct NodeSink {
	Node* node = nullptr;
	void operator()(GroupId g, Send n);
	void operator()(GroupId g, Committed n);
	void operator()(GroupId, RoleChanged) {}
	void operator()(GroupId, SendTransfer) {}
	void operator()(GroupId, ValidateImage) {}
	void operator()(GroupId, ActivateImage) {}
	void operator()(GroupId, CheckpointPublished) {}
	void operator()(GroupId, RepairCompleted) {}
	void operator()(GroupId, Fenced n) { std::fprintf(stderr, "fenced: %s\n", n.reason.c_str()); std::_Exit(3); }
	void operator()(GroupId, SnapshotNeeded) {}
	void operator()(GroupId, SnapshotTransmit) {}
	void operator()(GroupId, SnapshotReleased) {}
};

// One node: a loop thread, its journal host on real files, the native completion, a Driver.
struct Node {
	NodeId id;
	Cluster* cluster;
	asio::io_context context{1};
	asio::executor_work_guard<asio::io_context::executor_type> work{context.get_executor()};
	task::asio_scheduler scheduler{context.get_executor()};
	std::shared_ptr<j::AsioCompletionDriver<j::NativeCompletionQueue>> io;
	std::unique_ptr<j::Host> host;
	NodeSink sink;
	std::unique_ptr<Driver<NodeSink>> driver;
	task::cancel_source stop;
	std::thread thread;
	Node(NodeId n, Cluster* c, const std::filesystem::path& directory) : id(n), cluster(c) {
		std::filesystem::create_directories(directory);
		io = std::make_shared<j::AsioCompletionDriver<j::NativeCompletionQueue>>(scheduler, std::make_shared<j::NativeCompletionQueue>());
		host = std::make_unique<j::Host>(std::make_shared<j::PosixIO>(directory, j::PosixIOOptions{j::FlushMode::full}), j::Identity{'B', char('0' + n)}, j::HostOptions{1, {}});
		sink.node = this;
		driver = std::make_unique<Driver<NodeSink>>(Seams{task::scheduler_ref::of(scheduler), j::completion_ref::of(*io), *host, 0, 31 * n}, sink);
		thread = std::thread([this] { context.run(); });
	}
	template <class F> auto at(F f) {
		std::promise<decltype(f())> done;
		auto result = done.get_future();
		asio::post(context, [&] { done.set_value(f()); });
		return result.get();
	}
	void spawn(task::task<void> work) { task::spawn(task::scheduler_ref::of(scheduler), std::move(work), [](std::exception_ptr e) { if (e) { std::fprintf(stderr, "a task failed\n"); std::_Exit(4); } }); }
};
void NodeSink::operator()(GroupId g, Send n) {
	auto& peer = *node->cluster->nodes.at(n.peer - 1);
	asio::post(peer.context, [&peer, g, from = node->id, message = std::move(n.message)]() mutable { peer.driver->receive(g, Receive{from, std::move(message)}); });
}
void NodeSink::operator()(GroupId g, Committed n) {
	asio::post(node->context, [node = node, g, last = n.entries.back().index] { node->driver->applied(g, Applied{last}); });
}

struct Load {
	std::atomic<std::uint64_t> commits{0};
	std::vector<double> latencies;  // milliseconds, the measured window's, on the leader's loop
	Clock::time_point start, end;
	bool stopping = false;
};

task::task<void> proposer(Driver<NodeSink>* d, std::shared_ptr<Load> load, std::string payload) {
	while (!load->stopping) {
		const auto t = Clock::now();
		auto placed = co_await d->propose(group, payload);
		co_await d->committed(group, placed);
		const auto now = Clock::now();
		if (now >= load->start && now < load->end) {
			load->commits.fetch_add(1, std::memory_order_relaxed);
			load->latencies.push_back(std::chrono::duration<double, std::milli>(now - t).count());
		}
	}
}

int run(int argc, char** argv) {
	if (argc != 7) { std::fprintf(stderr, "usage: driver_pipeline_test bench DIR DEPTH SECONDS BYTES PROPOSERS\n"); return 2; }
	const std::filesystem::path directory = argv[2];
	const auto depth = std::uint32_t(std::strtoul(argv[3], nullptr, 10));
	const double seconds = std::strtod(argv[4], nullptr);
	const auto bytes = std::size_t(std::strtoull(argv[5], nullptr, 10));
	const auto proposers = std::size_t(std::strtoull(argv[6], nullptr, 10));
	std::filesystem::remove_all(directory);
	::umask(077);  // PosixIO refuses a group- or world-writable journal directory (a 002 umask's)
	Cluster cluster;
	for (NodeId n = 1; n <= 3; ++n) { cluster.nodes.push_back(std::make_unique<Node>(n, &cluster, directory / ("node" + std::to_string(n)))); }
	for (auto& node : cluster.nodes) {
		node->at([&] {
			auto* n = node.get();
			n->spawn(n->host->driver(0).run(j::completion_ref::of(*n->io), n->stop.token()));
			n->spawn(n->driver->run(n->stop.token()));
			GroupOptions o;
			o.configuration.local = n->id; o.configuration.voters = {1, 2, 3};
			o.configuration.cluster[0] = 'B'; o.configuration.configuration[0] = 'P';
			o.admission = j::AdmissionLimits{{std::uint64_t{4} << 30, 65536}, {1 << 20, 3}, {256u << 20, 4}, 64, 3};
			o.limits.command_bytes = std::max<std::size_t>(bytes, 4096);
			o.limits.log_bytes = std::size_t{4} << 30; o.limits.log_entries = std::size_t{1} << 22;
			o.scheduling = WorkerLimits{64, 128};  // a foreground burst above the deepest depth
			o.scheduling.flow = Flow{depth, std::uint64_t{4} << 20, 0};
			n->driver->open(group, std::move(o));
			n->spawn([](Driver<NodeSink>* d) -> task::task<void> { co_await d->create(group, j::Identity{'G', 'B'}); }(n->driver.get()));
			return 0;
		});
	}
	Node* leader = nullptr;
	for (auto deadline = Clock::now() + std::chrono::seconds(30); !leader && Clock::now() < deadline;) {
		std::this_thread::sleep_for(std::chrono::milliseconds(20));
		for (auto& node : cluster.nodes) {
			const auto s = node->at([&] { return node->driver->state(group); });
			if (s && s->role == Role::Leader && s->committed >= 1) { leader = node.get(); }
		}
	}
	if (!leader) { std::fprintf(stderr, "no leader\n"); std::_Exit(5); }
	auto load = std::make_shared<Load>();
	const auto warm = std::chrono::seconds(1);
	const auto window = std::chrono::duration_cast<Clock::duration>(std::chrono::duration<double>(seconds));
	auto batches = [&] { return leader->at([&] { return leader->driver->groups_.at(group)->worker->storage_frontier().sequence; }); };
	leader->at([&] {
		load->start = Clock::now() + warm; load->end = load->start + window;
		for (std::size_t i = 0; i < proposers; ++i) { leader->spawn(proposer(leader->driver.get(), load, std::string(bytes, char('a' + i % 26)))); }
		return 0;
	});
	std::this_thread::sleep_until(load->start);
	const auto first = batches();
	std::this_thread::sleep_until(load->end);
	const auto last = batches();
	auto latencies = leader->at([&] { load->stopping = true; return load->latencies; });
	std::sort(latencies.begin(), latencies.end());
	const auto commits = load->commits.load();
	const double rate = double(commits) / seconds;
	const double p50 = latencies.empty() ? 0 : latencies[latencies.size() / 2];
	const double p99 = latencies.empty() ? 0 : latencies[latencies.size() * 99 / 100];
	std::printf("depth %u bytes %zu proposers %zu: %.0f commits/s, %.2f MB/s, commit p50 %.2f ms p99 %.2f ms, leader batches %llu (%.2f commits per batch)\n",
		depth, bytes, proposers, rate, rate * double(bytes) / 1e6, p50, p99, (unsigned long long)(last - first), last > first ? double(commits) / double(last - first) : 0.0);
	std::fflush(stdout);
	std::filesystem::remove_all(directory);
	std::_Exit(0);  // the loops still run; the measurement is done
}

}  // namespace bench
#endif

}  // namespace

int main(int argc, char** argv) {
	const std::string which = argc > 1 ? argv[1] : "";
#if defined(CONSENSUS_PIPELINE_BENCH)
	if (which == "bench") { return bench::run(argc, argv); }
	std::fprintf(stderr, "usage: consensus_driver_pipeline_bench bench DIR DEPTH SECONDS BYTES PROPOSERS\n");
	return 2;
#else
	if (which.empty() || which == "lone") { lone(); }
	if (which.empty() || which == "three") { three(); }
	if (which.empty() || which == "waits") { waits(); }
	if (which.empty() || which == "depth_one") { depth_one(); }
	if (which.empty() || which == "staged") { staged(); }
	if (which.empty() || which == "frame_cap") { frame_cap(); }
	std::cout << "driver_pipeline_test: " << checks << " checks, " << failures << " failures\n";
	return failures ? 1 : 0;
#endif
}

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

// Leave and rejoin (docs/DRIVER.md, Leave and rejoin): three voters, each a host on a faultfs disk
// with one loop on an inline_scheduler. The leader removes node 3; node 3 checkpoints and leaves,
// which deletes its group from its host; the leader adds node 3 back as a learner under a new
// incarnation, and node 3 creates the group fresh and catches up. `driver_leave_test [case]`:
//   log        node 3 catches up from the leader's log, its first range from index 1
//   snapshot   the leader checkpointed past the log node 3 needs: node 3 installs its image
//   released   node 3's group has records past its checkpoint: its close releases it, and leave
//              deletes it all the same; node 3 rejoins by log
//   not_open   leave on an id not open deletes a closed group, and on one the host does not hold,
//              nothing
//   busy       a record of the released group is staged: leave waits for its turn, then deletes
//   in_doubt   the delete's first commit fails (EIO): leave fails with close_in_doubt until a
//              restart, which finds the group whole or gone; a leave then deletes what is left
//   in_doubt_nospace
//              the same, the first commit's shard write failing with ENOSPC
//   past_commit
//              the delete fails after its first commit: the group is gone, leave fails with the
//              IO error, and a repeated leave completes
//   crash, crash_released
//              node 3's disk loses power at each of its operations through the leave of a closed
//              (a released) group (`crash STRIDE`: every STRIDE-th): it restarts with the whole
//              old replica or none of it, then leaves and rejoins (A2)
#include "consensus/driver.h"
#include "faultlab/faultfs.h"

#include <algorithm>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <iostream>
#include <limits>
#include <map>
#include <set>
#include <string>
#include <system_error>
#include <utility>
#include <variant>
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

constexpr std::uint64_t ms = 1'000'000;
constexpr GroupId group = 43;
constexpr Timing timing{20, 40, 100, 200, 3000};
const j::TurnLogOptions turn_options{64 * 1024, 1024, 1, 4, 4096};
const j::AdmissionLimits admission{{256u << 20, 8192}, {256 * 1024, 3}, {64u << 20, 4}, 32, 3};
constexpr NodeId rejoined = 4;  // node 3's incarnation once added back

Limits limits() { Limits l; l.command_bytes = 1024; l.rpc_bytes = 4096; l.log_bytes = 64 * 1024; l.log_entries = 64; l.control_entries = 4; l.rpc_entries = 8; return l; }

// The application's image: the payloads it applied, each length-prefixed.
std::string encode_image(const std::vector<std::string>& applied) {
	std::string bytes;
	for (const auto& p : applied) { const auto n = static_cast<std::uint32_t>(p.size()); bytes.append(reinterpret_cast<const char*>(&n), 4); bytes += p; }
	return bytes;
}
std::vector<std::string> decode_image(std::string_view bytes) {
	std::vector<std::string> applied;
	while (bytes.size() >= 4) {
		std::uint32_t n = 0; std::memcpy(&n, bytes.data(), 4); bytes.remove_prefix(4);
		applied.emplace_back(bytes.substr(0, n)); bytes.remove_prefix(n);
	}
	return applied;
}
std::string read_all(j::ArtifactReader& image) {
	std::string bytes(static_cast<std::size_t>(image.descriptor().length), '\0');
	for (std::size_t at = 0; at < bytes.size();) {
		at += image.read_at(at, std::span<char>(bytes.data() + at, std::min<std::size_t>(65536, bytes.size() - at)));
	}
	return bytes;
}
struct Capture {
	std::string image; std::size_t at = 0; Index through; Term term;
	CaptureMetadata metadata() const { return {0, through, term, 0}; }
	std::size_t read(std::span<char> out) {
		auto n = std::min(out.size(), image.size() - at);
		std::copy_n(image.data() + at, n, out.data()); at += n; return n;
	}
};

struct Cluster;
struct Node;

struct Sink {
	Cluster* cluster = nullptr;
	Node* node = nullptr;
	void operator()(GroupId, Send);
	void operator()(GroupId, Committed);
	void operator()(GroupId, RoleChanged) {}
	void operator()(GroupId, SendTransfer);
	void operator()(GroupId, ValidateImage);
	void operator()(GroupId, ActivateImage);
	void operator()(GroupId, CheckpointPublished) {}
	void operator()(GroupId, RepairCompleted) {}
	void operator()(GroupId, SnapshotNeeded) {}
	void operator()(GroupId, SnapshotTransmit) {}
	void operator()(GroupId, SnapshotReleased) {}
	void operator()(GroupId, Fenced f) { fenced = f.reason; }
	std::string fenced;
};
static_assert(sink<Sink>);

std::shared_ptr<j::IO> host_io(fl::filesystem& disk) {
	const auto names = disk.list();
	if (std::find(names.begin(), names.end(), "host") == names.end()) { disk.make_directory("host"); }
	return std::make_shared<fl::io>(disk, "host");
}
const fl::crash_policy sector_cut{.size = fl::size_pick::sector};

// A node: its host, one loop, its Driver and its application. `incarnation` is its member id.
struct Node {
	NodeId id = 0, incarnation = 0;
	fl::filesystem disk;
	std::uint64_t cut_from = 0, cut_after = std::numeric_limits<std::uint64_t>::max(), crashes = 0;
	void cut_at(std::uint64_t k) { cut_from = disk.mutations(); cut_after = k; disk.power_off_after(k - 1); }
	bool dead() const { return disk.mutations() - cut_from >= cut_after; }
	task::inline_scheduler scheduler;
	j::InlineCompletion io;
	std::unique_ptr<j::Host> host;
	Sink sink;
	std::unique_ptr<Driver<Sink>> driver;
	std::unique_ptr<task::cancel_source> stop, turns_stop;
	bool turns_done = true, driver_done = true;
	std::vector<std::string> applied;
	std::optional<Index> applying;
	std::optional<Token> validation, activation;
	std::vector<std::string> image;     // the image validation read
	std::vector<std::string> restored;  // the image recovery restored
	int activations = 0;
	Index first = 0;                 // the first index a Committed range delivered

	void boot(Cluster& c, std::uint64_t now);
	void run() {
		std::size_t budget = 1'000'000;
		scheduler.run_until([&] { return --budget == 0; });
		if (!budget) { check(false, "node " + std::to_string(id) + "'s loop spins"); std::exit(1); }
	}
	void halt() {
		stop->request(task::cancel_reason::shutdown); turns_stop->request(task::cancel_reason::shutdown);
		run();
		check(turns_done && driver_done, "node " + std::to_string(id) + "'s loop stops");
		driver.reset(); host.reset();
	}
	void shut() {
		if (!driver) { return; }
		bool closed = false;
		task::spawn(task::scheduler_ref::of(scheduler), driver->close(group), [&](std::exception_ptr) { closed = true; });
		run();
		check(closed, "node " + std::to_string(id) + "'s group closes");
		halt();
	}
	// Stops the loop's turn driver, so staged records stay staged; resume_turns runs it again.
	void pause_turns() {
		turns_stop->request(task::cancel_reason::shutdown);
		run();
		check(turns_done, "node " + std::to_string(id) + "'s turn driver stops");
	}
	void resume_turns() {
		turns_stop = std::make_unique<task::cancel_source>();
		turns_done = false;
		task::spawn(task::scheduler_ref::of(scheduler), host->driver(0).run(j::completion_ref::of(io), turns_stop->token()), [this](std::exception_ptr) { turns_done = true; });
		run();
	}
	std::optional<Driver<Sink>::GroupState> state() const { return driver ? driver->state(group) : std::nullopt; }
	j::GroupStatus status() const { return host->status(group); }
	// The files the host keeps of the group: its checkpoint artifacts.
	std::size_t files() {
		std::size_t n = 0;
		for (const auto& name : disk.list("host")) { n += name.starts_with(j::host_detail::group_prefix(group)); }
		return n;
	}
	// Runs a call on the loop to its end, with no clock advance; its error, if any.
	template <class T> std::exception_ptr call(task::task<T> work, bool* done = nullptr) {
		bool finished = false; std::exception_ptr error;
		task::spawn(task::scheduler_ref::of(scheduler), std::move(work), [&](std::exception_ptr e, auto&&...) { finished = true; error = e; });
		run();
		if (done) { *done = finished; } else { check(finished, "node " + std::to_string(id) + "'s call completes on its loop"); }
		return error;
	}
};

struct Packet { NodeId from, to; std::variant<Message, std::string> body; };

std::string what(std::exception_ptr error) {
	if (!error) { return "none"; }
	try { std::rethrow_exception(error); } catch (const std::exception& e) { return e.what(); } catch (...) { return "?"; }
}

struct Cluster {
	std::map<NodeId, Node> nodes;
	std::map<NodeId, NodeId> homes{{1, 1}, {2, 2}, {3, 3}, {rejoined, 3}};  // incarnation to node
	std::deque<Packet> network;
	std::set<NodeId> isolated;  // nodes
	std::uint64_t now = 1;
	std::map<Index, Term> terms;
	Cluster() {
		for (NodeId id = 1; id <= 3; ++id) { auto& n = nodes[id]; n.id = n.incarnation = id; n.boot(*this, now); }
		for (auto& [id, n] : nodes) { open(n); check(!n.call(n.driver->create(group, identity(n))), "node " + std::to_string(id) + " creates its group"); }
	}
	~Cluster() { for (auto& [id, n] : nodes) { n.shut(); } }
	static j::Identity identity(const Node& n) { return {'L', static_cast<char>('0' + n.incarnation)}; }
	// The founding voters' options; node 3's rejoin is a joiner's: no voters, its new incarnation.
	static GroupOptions options(const Node& n) {
		GroupOptions o;
		o.configuration.local = n.incarnation;
		if (n.incarnation != rejoined) { o.configuration.voters = {1, 2, 3}; }
		o.configuration.cluster[0] = 'L'; o.configuration.configuration[0] = 'V';
		o.admission = admission; o.limits = limits(); o.timing = timing; o.scheduling = WorkerLimits{16, 128};
		o.snapshots = SnapshotLimits{7, 1 << 20, 2};
		return o;
	}
	void open(Node& n) { n.driver->open(group, options(n)); }
	// Recovers node n's group from its disk; the application restores the checkpoint's image.
	std::exception_ptr recover(Node& n) {
		open(n);
		n.applied.clear(); n.applying.reset();
		n.restored.clear();
		return n.call(n.driver->recover(group, [&n](j::ArtifactReader& image) { n.applied = n.restored = decode_image(read_all(image)); }));
	}
	// Restarts node n on its disk; after a power cut at the disk's current state.
	void reboot(Node& n, bool power_cut) {
		if (power_cut) {
			n.disk.power_off_after(0);
			n.halt();
			n.disk.crash(++n.crashes, sector_cut);
			n.cut_after = std::numeric_limits<std::uint64_t>::max();
		} else {
			n.shut();
		}
		n.boot(*this, now);
		n.applied.clear(); n.applying.reset(); n.validation.reset(); n.activation.reset(); n.sink.fenced.clear();
	}
	bool cut(NodeId from, NodeId to) const { return isolated.count(homes.at(from)) || isolated.count(homes.at(to)); }
	void round(std::uint64_t dt = 5) {
		now += dt;
		for (auto& [id, n] : nodes) { if (n.driver) { n.scheduler.advance(dt * ms); n.run(); } }
		for (std::size_t k = network.size(); k; --k) {
			auto p = std::move(network.front()); network.pop_front();
			auto& to = nodes.at(homes.at(p.to));
			if (cut(p.from, p.to) || !to.driver || to.incarnation != p.to) { continue; }
			if (auto* m = std::get_if<Message>(&p.body)) { to.driver->receive(group, Receive{p.from, std::move(*m)}); }
			else { to.driver->transfer(group, p.from, std::move(std::get<std::string>(p.body))); }
			to.run();
		}
		for (auto& [id, n] : nodes) { answer(n); }
	}
	void answer(Node& n) {
		if (!n.driver) { return; }
		if (n.applying) { n.driver->applied(group, Applied{*n.applying}); n.applying.reset(); n.run(); }
		if (n.validation) { n.driver->validated(group, *std::exchange(n.validation, std::nullopt)); n.run(); }
		if (n.activation) { n.driver->activated(group, *std::exchange(n.activation, std::nullopt)); n.run(); }
	}
	Node* leader() {
		for (auto& [id, n] : nodes) { auto s = n.state(); if (s && s->role == Role::Leader && !isolated.count(id)) { return &n; } }
		return nullptr;
	}
	template <class P> bool until(P done, int rounds = 4000) {
		for (int r = 0; r < rounds; ++r) { if (done()) { return true; } round(); }
		return done();
	}
	// Places a command, or a membership change, on the leader and waits for it to commit there.
	template <class Make> std::optional<Placement> place(Make make) {
		for (int attempt = 0; attempt < 20; ++attempt) {
			until([&] { return leader() != nullptr; });
			auto* l = leader();
			if (!l) { continue; }
			bool done = false; std::optional<Placement> placed;
			task::spawn(task::scheduler_ref::of(l->scheduler), make(*l), [&](std::exception_ptr e, std::optional<Placement> p) { done = true; if (!e) { placed = p; } });
			l->run();
			until([&] { return done; });
			if (!placed) { continue; }
			if (until([&] { auto s = l->state(); return !s || s->committed >= placed->index; }) && l->state()) { return placed; }
		}
		return std::nullopt;
	}
	// A command every reachable member applies.
	Placement commit(const std::string& command) {
		auto placed = place([&](Node& l) { return l.driver->propose(group, command); });
		check(placed.has_value(), "the leader places " + command);
		if (!placed) { return {}; }
		until([&] {
			for (auto& [id, n] : nodes) { if (!isolated.count(id) && n.driver && n.state() && n.applied.size() < placed->index) { return false; } }
			return true;
		});
		return *placed;
	}
	// The leader's next membership: `change` applied to the one in force.
	template <class Change> bool change(Change edit) {
		auto placed = place([&](Node& l) { Membership next = l.state()->membership; edit(next); return l.driver->change_membership(group, std::move(next)); });
		return placed.has_value();
	}
	// The node checkpoints what its application applied.
	bool checkpoint(Node& n) {
		answer(n);
		const Index through = n.applied.size();
		bool done = false;
		auto error = n.call(n.driver->checkpoint(group, 1 << 20, Capture{encode_image(n.applied), 0, through, terms[through]}), &done);
		if (!done) { until([&] { return done; }); }
		if (error) { std::cerr << "node " << n.id << "'s checkpoint: " << what(error) << '\n'; }
		return done && !error;
	}
	// The leader removes node 3's incarnation; node 3 is then cut off, as a drained node is.
	void remove_three() {
		for (int k = 0; k < 3; ++k) { commit("before" + std::to_string(k)); }
		check(change([](Membership& m) { std::erase_if(m.members, [](const Member& x) { return x.incarnation == 3; }); }), "the leader removes node 3");
		isolated.insert(3);
		commit("removed");
		auto* l = leader();
		check(l && l->id != 3 && !find_member(l->state()->membership, 3), "a leader among 1 and 2, node 3 out of its membership");
	}
	// Node 3, its group deleted, rejoins: the leader adds it back as a learner under its new
	// incarnation, and node 3 creates the group fresh and catches up.
	void rejoin() {
		auto& three = nodes.at(3);
		check(three.status() == j::GroupStatus::none && three.files() == 0, "node 3's host keeps nothing of the group");
		three.incarnation = rejoined; three.applied.clear(); three.first = 0; three.activations = 0;
		isolated.erase(3);
		check(change([](Membership& m) { m.members.push_back({rejoined, 3, MemberRole::Learner}); m.next_incarnation = rejoined + 1; }), "the leader adds node 3 back as a learner");
		open(three);
		check(!three.call(three.driver->create(group, identity(three))), "node 3 creates the group fresh");
		const auto placed = commit("after");
		auto* l = leader();
		auto s = three.state();
		check(s && s->applied >= placed.index, "node 3 applies past its rejoin");
		check(l && three.applied == l->applied, "node 3's application state equals the leader's");
		const auto* self = s ? find_member(s->membership, rejoined) : nullptr;
		check(self && self->role == MemberRole::Learner && self->node == 3 && !find_member(s->membership, 3), "node 3 is a learner under its new incarnation");
		check(three.sink.fenced.empty(), "node 3 never fences");
	}
};

void Node::boot(Cluster& c, std::uint64_t now) {
	host = std::make_unique<j::Host>(host_io(disk), j::Identity{'N', static_cast<char>('0' + id)}, j::HostOptions{1, turn_options});
	sink = Sink{&c, this};
	scheduler.advance(now * ms - std::min(now * ms, scheduler.now()));
	driver = std::make_unique<Driver<Sink>>(Seams{task::scheduler_ref::of(scheduler), j::completion_ref::of(io), *host, 0, 31 + id}, sink);
	stop = std::make_unique<task::cancel_source>();
	driver_done = false;
	task::spawn(task::scheduler_ref::of(scheduler), driver->run(stop->token()), [this](std::exception_ptr) { driver_done = true; });
	resume_turns();
}

void Sink::operator()(GroupId, Send s) { cluster->network.push_back({node->incarnation, s.peer, std::move(s.message)}); }
void Sink::operator()(GroupId, SendTransfer t) { cluster->network.push_back({node->incarnation, t.peer, std::move(t.frame)}); }
void Sink::operator()(GroupId, Committed c) {
	check(c.first == node->applied.size() + 1, "node " + std::to_string(node->id) + " gets the range after what it applied: " + std::to_string(c.first) + " after " + std::to_string(node->applied.size()));
	if (!node->first) { node->first = c.first; }
	for (auto& e : c.entries) { node->applied.push_back(e.payload); cluster->terms[e.index] = e.term; }
	node->applying = c.entries.back().index;
}
void Sink::operator()(GroupId, ValidateImage v) { node->image = decode_image(read_all(v.image)); node->validation = v.token; }
void Sink::operator()(GroupId, ActivateImage a) {
	++node->activations;
	auto image = decode_image(read_all(a.image));
	check(image.size() == a.boundary.index && image == node->image, "the activated image is the validated one, through its boundary");
	node->applied = std::move(image);
	node->activation = a.token;
}

// Node 3 checkpoints and leaves: its group is deleted from its host.
void leave(Cluster& c) {
	auto& three = c.nodes.at(3);
	check(c.checkpoint(three), "node 3 checkpoints");
	const auto error = three.call(three.driver->leave(group));
	check(!error, "node 3 leaves: " + what(error));
	check(!three.state() && three.driver->groups() == 0, "the Driver holds no row of the group");
}

// A1: node 3 rejoins fresh and catches up from the leader's log, from index 1.
void by_log() {
	Cluster c;
	c.remove_three();
	leave(c);
	c.rejoin();
	auto& three = c.nodes.at(3);
	check(three.first == 1 && three.activations == 0, "node 3 caught up by log from index 1, with no image: first " + std::to_string(three.first));
}

// A1: the leader's checkpoint compacted the log node 3 needs: node 3 rejoins by its image.
void by_snapshot() {
	Cluster c;
	c.remove_three();
	leave(c);
	for (int k = 0; k < 12; ++k) { c.commit("during" + std::to_string(k)); }
	for (NodeId id : {1, 2}) { check(c.checkpoint(c.nodes.at(id)), "node " + std::to_string(id) + " checkpoints"); }
	c.rejoin();
	auto& three = c.nodes.at(3);
	check(three.activations == 1 && three.first > 1, "node 3 caught up by the leader's image, then its log: first range " + std::to_string(three.first));
}

template <class E> bool is(std::exception_ptr error) {
	try { if (error) { std::rethrow_exception(error); } } catch (const E&) { return true; } catch (...) {}
	return false;
}
// A std::system_error's errno, or 0.
int error_number(std::exception_ptr error) {
	try { if (error) { std::rethrow_exception(error); } } catch (const std::system_error& e) { return e.code().value(); } catch (...) {}
	return 0;
}

// Node 3 checkpoints, then takes the commands and the removal of remove_three: its group's records
// pass its checkpoint, so a close releases it rather than closing it into the host's table.
void remove_past_checkpoint(Cluster& c) {
	c.commit("early");
	check(c.checkpoint(c.nodes.at(3)), "node 3 checkpoints");
	c.remove_three();
}

// A1: leave deletes a released group: node 3 rejoins fresh by log, from index 1.
void released() {
	Cluster c;
	remove_past_checkpoint(c);
	auto& three = c.nodes.at(3);
	const auto before = three.applied;
	check(!three.call(three.driver->close(group)) && three.status() == j::GroupStatus::stored, "node 3's close releases its group");
	check(!c.recover(three), "node 3 recovers its released group");
	c.until([&] { return three.applied.size() >= before.size(); }, 100);
	check(!three.restored.empty() && three.restored.size() < before.size() && three.applied == before, "node 3 holds its image and the records past it: " + std::to_string(three.restored.size()) + " and " + std::to_string(three.applied.size()) + " of " + std::to_string(before.size()));
	const auto error = three.call(three.driver->leave(group));
	check(!error, "node 3 leaves its released group: " + what(error));
	check(!three.state() && three.driver->groups() == 0, "the Driver holds no row of the group");
	c.rejoin();
	check(three.first == 1 && three.activations == 0, "node 3 caught up by log from index 1, with no image: first " + std::to_string(three.first));
}

// Leave on an id not open deletes a closed group, and on one the host does not hold, nothing.
void not_open() {
	Cluster c;
	c.remove_three();
	auto& three = c.nodes.at(3);
	check(c.checkpoint(three), "node 3 checkpoints");
	check(!three.call(three.driver->close(group)) && three.status() == j::GroupStatus::closed, "node 3 closes into its host's table");
	const auto files = three.files();
	check(files > 0, "the closed group keeps its checkpoint's artifacts: " + std::to_string(files));
	const auto error = three.call(three.driver->leave(group));
	check(!error && three.status() == j::GroupStatus::none && three.files() == 0, "leave on an id not open deletes the closed group: " + what(error));
	check(!three.call(three.driver->leave(group)), "leave on an id the host does not hold completes");
	check(three.driver->groups() == 0, "the Driver holds no row of the group");
	c.rejoin();
}

// EWOULDBLOCK: a record of the released group is staged, so the delete is refused until its turn
// completes; leave waits for that turn, deleting nothing, then deletes the group.
void busy() {
	Cluster c;
	remove_past_checkpoint(c);
	auto& three = c.nodes.at(3);
	check(!three.call(three.driver->close(group)) && three.status() == j::GroupStatus::stored, "node 3's close releases its group");
	three.pause_turns();
	auto& turns = three.host->driver(0);
	(void)turns.live(group);  // indexed again, as at a release whose records are still staged: settle evicted it
	turns.stage(j::TurnRecord{group, turns.sequence(group) + 1, j::TurnRecordKind::Batch, "staged"});
	bool done = false; std::exception_ptr error;
	task::spawn(task::scheduler_ref::of(three.scheduler), three.driver->leave(group), [&](std::exception_ptr e) { done = true; error = e; });
	three.run();
	check(!done && turns.staged(group) && three.status() == j::GroupStatus::stored && three.driver->groups() == 1, "the leave waits for the staged record's turn and deletes nothing");
	three.resume_turns();
	check(done && !error, "the leave completes once the turn does: " + what(error));
	check(!turns.staged(group) && three.status() == j::GroupStatus::none && three.files() == 0, "the leave deleted the group");
	check(three.driver->groups() == 0, "the Driver holds no row of the group");
	c.rejoin();
}

// The delete's first commit fails (`fault`), so the group is in doubt, whatever the errno: leave
// fails with close_in_doubt, again until the host reopens. A clean restart finds the group whole
// or gone; whole, it recovers intact and leaves.
void in_doubt(fl::fault fault) {
	Cluster c;
	remove_past_checkpoint(c);
	auto& three = c.nodes.at(3);
	const auto before = three.applied;
	check(!three.call(three.driver->close(group)) && three.status() == j::GroupStatus::stored, "node 3's close releases its group");
	three.disk.add_fault(fault);
	auto error = three.call(three.driver->leave(group));
	three.disk.clear_faults();
	check(is<close_in_doubt>(error), "the leave whose commit fails ends with close_in_doubt: " + what(error));
	const auto mutations = three.disk.mutations();
	error = three.call(three.driver->leave(group));
	check(is<close_in_doubt>(error) && three.disk.mutations() == mutations, "a second leave ends with close_in_doubt and writes nothing: " + what(error));
	check(three.driver->groups() == 0, "the Driver holds no row of the group");
	c.reboot(three, false);
	const auto status = three.status();
	if (status == j::GroupStatus::none) {
		check(three.files() == 0, "a group gone leaves no file");
	} else {
		check(status == j::GroupStatus::stored, "a group whole is released: " + std::to_string(int(status)));
		check(!c.recover(three), "node 3 recovers its whole group");
		c.until([&] { return three.applied.size() >= before.size(); }, 100);
		check(three.applied == before, "node 3 holds every record: " + std::to_string(three.applied.size()) + " of " + std::to_string(before.size()));
		error = three.call(three.driver->leave(group));
		check(!error, "node 3 leaves after the restart: " + what(error));
	}
	std::cerr << "in_doubt: the restart finds the group " << (status == j::GroupStatus::none ? "gone" : "whole") << '\n';
	c.rejoin();
}

// The delete fails after its first commit (an artifact's unlink, their directory sync, the second
// commit): the group is gone, so leave fails with the IO error, not close_in_doubt; a repeated
// leave completes and the host's reopen keeps nothing. Each fault's position is the step it names:
// the leave's state when the fault fires (artifacts left, commits renamed, file syncs run, the
// fault's own included) is checked, so a position the delete's order shifted fails by value.
void past_commit() {
	struct step {
		fl::fault fault;
		std::string at;
		std::size_t removed;  // artifacts unlinked before the fault fires
		std::uint64_t renames, syncs;
	};
	const step steps[]{
		{fl::fault{fl::op::remove, 4, EIO, false}, "an artifact's unlink (the second)", 1, 1, 1},
		{fl::fault{fl::op::sync_directory, 4, EIO, false}, "the unlinks' directory sync", 4, 1, 1},
		{fl::fault{fl::op::sync, 2, EIO, false}, "the second commit's file sync", 4, 1, 2},
		{fl::fault{fl::op::replace, 2, EIO, false}, "the second commit's rename", 4, 2, 2},
	};
	for (const auto& [fault, at, removed, renames, syncs] : steps) {
		Cluster c;
		remove_past_checkpoint(c);
		auto& three = c.nodes.at(3);
		check(c.checkpoint(three), at + ": node 3 checkpoints again, so its group keeps artifacts");
		check(!three.call(three.driver->close(group)) && three.files() > 0, at + ": node 3 closes its group");
		const std::size_t artifacts = three.files();
		const std::uint64_t renamed = three.disk.operations(fl::op::replace), synced = three.disk.operations(fl::op::sync);
		three.disk.add_fault(fault);
		const auto error = three.call(three.driver->leave(group));
		const auto state = "artifacts left " + std::to_string(three.files()) + " of " + std::to_string(artifacts) + ", renames " + std::to_string(three.disk.operations(fl::op::replace) - renamed) + ", file syncs " + std::to_string(three.disk.operations(fl::op::sync) - synced);
		check(artifacts == 4 && artifacts - three.files() == removed && three.disk.operations(fl::op::replace) - renamed == renames && three.disk.operations(fl::op::sync) - synced == syncs, at + ": the fault hit that step, not another (" + state + ", expected " + std::to_string(4 - removed) + " left, " + std::to_string(renames) + ", " + std::to_string(syncs) + ")");
		three.disk.clear_faults();
		check(error_number(error) == EIO && !is<close_in_doubt>(error), at + " fails the leave with the IO error: " + what(error));
		check(three.status() == j::GroupStatus::none && three.driver->groups() == 0, at + ": the group is gone and the Driver holds no row of it");
		const auto again = three.call(three.driver->leave(group));
		check(!again, at + ": a repeated leave completes: " + what(again));
		c.reboot(three, false);
		check(three.status() == j::GroupStatus::none && three.files() == 0, at + ": the reopened host keeps nothing of the group");
		c.rejoin();
	}
}

// A2: node 3's disk fails at its k-th operation from the leave's start, for every k through the
// whole leave (or every stride-th); it restarts with the whole old replica or none of it. A closed
// replica checkpointed through its last record; a released one has records past its checkpoint.
std::uint64_t stride = 1;
void crash(bool released) {
	auto setup = [released](Cluster& c) {
		if (released) { remove_past_checkpoint(c); } else { c.remove_three(); check(c.checkpoint(c.nodes.at(3)), "node 3 checkpoints"); }
	};
	std::uint64_t span = 0;
	{
		Cluster c;
		setup(c);
		auto& three = c.nodes.at(3);
		const auto from = three.disk.mutations();
		check(!three.call(three.driver->leave(group)), "the uncut leave");
		span = three.disk.mutations() - from;
	}
	std::uint64_t cuts = 0, old_replica = 0, none = 0, closed = 0;
	for (std::uint64_t k = 1; k <= span && !failures; k += stride) {
		Cluster c;
		setup(c);
		auto& three = c.nodes.at(3);
		const auto before = three.applied;
		three.cut_at(k);
		bool done = false;
		const auto error = three.call(three.driver->leave(group), &done);
		if (!three.dead()) { check(done && !error, "the leave finishes before operation " + std::to_string(k)); continue; }
		++cuts;
		c.reboot(three, true);
		const auto status = three.status();
		const auto at = "a cut at operation " + std::to_string(k);
		if (status == j::GroupStatus::none) {
			++none;
			check(three.files() == 0, at + " leaves no file of the deleted group");
		} else {
			++old_replica; closed += status == j::GroupStatus::closed;
			check(released ? status == j::GroupStatus::stored : (status == j::GroupStatus::closed || status == j::GroupStatus::stored), at + " keeps the group " + (released ? "released" : "closed or stored") + ", not " + std::to_string(int(status)));
			const auto recovered = c.recover(three);
			check(!recovered, at + " recovers the old replica: " + what(recovered));
			if (released) {
				c.until([&] { return three.applied.size() >= before.size(); }, 100);
				check(!three.restored.empty() && three.restored.size() < before.size() && three.applied == before, at + " recovers the whole old replica, its image and every record past it: " + std::to_string(three.applied.size()) + " of " + std::to_string(before.size()));
			} else {
				check(three.restored == before, at + " recovers the whole old replica: " + std::to_string(three.restored.size()) + " of " + std::to_string(before.size()) + " entries");
			}
			const auto again = three.call(three.driver->leave(group));
			check(!again, at + ": the old replica leaves: " + what(again));
		}
		c.rejoin();
	}
	check(cuts > 0 && old_replica > 0 && none > 0, "cuts land before the delete and after it");
	if (!released) { check(closed > 0, "cuts land between the close and the delete"); }
	std::cerr << (released ? "crash_released: " : "crash: ") << span << " operations, " << cuts << " cuts: " << old_replica << " old replicas (" << closed << " closed), " << none << " deleted\n";
}

const std::map<std::string, void (*)()> cases{
	{"log", &by_log},
	{"snapshot", &by_snapshot},
	{"released", &released},
	{"not_open", &not_open},
	{"busy", &busy},
	{"in_doubt", [] { in_doubt(fl::fault{fl::op::sync_directory, 1, EIO, false}); }},
	{"in_doubt_nospace", [] { in_doubt(fl::fault{fl::op::write, 1, ENOSPC, false}); }},
	{"past_commit", &past_commit},
	{"crash", [] { crash(false); }},
	{"crash_released", [] { crash(true); }},
};

}  // namespace

int main(int argc, char** argv) {
	if (argc > 1) {
		auto found = cases.find(argv[1]);
		if (found == cases.end()) { std::cerr << "unknown case " << argv[1] << '\n'; return 2; }
		std::cerr << "case " << argv[1] << '\n';
		if (argc > 2) { stride = std::max<std::uint64_t>(1, std::strtoull(argv[2], nullptr, 10)); }
		found->second();
	} else {
		for (const auto& [name, run] : cases) { std::cerr << "case " << name << '\n'; run(); }
	}
	std::cout << checks << " leave checks, " << failures << " failures\n";
	return failures ? 1 : 0;
}

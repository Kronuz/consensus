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

// Create from a capture (docs/DRIVER.md): each node a host on a faultfs disk with one loop on an
// inline_scheduler; a group founded from a capture at (through, capture_term) with hard term
// `term`. `driver_found_test [case]`:
//   found     three voters found from one capture: the durable state by value (hard state, base,
//             bundle, image, configuration and founding roles), then a leader at term + 1 commits
//             a new entry at through + 1 and checkpoints at epoch 0 (A1)
//   refused   a stored, a closed and an opened group (exists), a term below the capture's and a
//             cancelled token fail by name and change nothing on disk (A3)
//   abandoned a cancel and a capture's throw mid-founding leave the group absent, the Sink
//             unfenced; the id then founds whole
//   cut       the disk loses power at each operation of the founding (`cut STRIDE`: every
//             STRIDE-th), each cut ended 18 ways: the reopen finds the group absent or whole at the
//             capture's base and term, never at base 0, term 0 (A2)
#include "consensus/driver.h"
#include "faultlab/faultfs.h"

#include <algorithm>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <functional>
#include <iostream>
#include <limits>
#include <map>
#include <set>
#include <string>
#include <system_error>
#include <utility>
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
constexpr GroupId group = 47;
constexpr Timing timing{20, 40, 100, 200, 3000};
const j::TurnLogOptions turn_options{64 * 1024, 1024, 1, 4, 4096};
const j::AdmissionLimits admission{{256u << 20, 8192}, {256 * 1024, 3}, {64u << 20, 4}, 32, 3};
// The capture: its boundary, and a term past it, as strata's refound passes T_b + 2^32.
constexpr Index through = 6;
constexpr Term capture_term = 3;
constexpr Term term = capture_term + (Term{1} << 32);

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
// The source's applied entries through `through`; padded past two chunks so a founding reads
// several, and a cut can land between them.
std::vector<std::string> source_entries() {
	std::vector<std::string> entries;
	for (Index i = 1; i <= through; ++i) { entries.push_back("source" + std::to_string(i) + std::string(30000, char('a' + i))); }
	return entries;
}
struct Capture {
	std::string image; std::size_t at = 0; Index boundary = through; Term at_term = capture_term; std::uint64_t epoch = 0;
	std::function<void(std::size_t)> on_read;  // called with the read's ordinal, from 0
	std::size_t reads = 0;
	CaptureMetadata metadata() const { return {0, boundary, at_term, epoch}; }
	std::size_t read(std::span<char> out) {
		if (on_read) { on_read(reads); }
		++reads;
		auto n = std::min(out.size(), image.size() - at);
		std::copy_n(image.data() + at, n, out.data()); at += n; return n;
	}
};
Capture source() { return Capture{encode_image(source_entries())}; }

struct Cluster;
struct Node;

struct Sink {
	Cluster* cluster = nullptr;
	Node* node = nullptr;
	void operator()(GroupId, Send);
	void operator()(GroupId, Committed);
	void operator()(GroupId, RoleChanged) {}
	void operator()(GroupId, SendTransfer) {}
	void operator()(GroupId, ValidateImage) {}
	void operator()(GroupId, ActivateImage) {}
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

std::string what(std::exception_ptr error) {
	if (!error) { return "none"; }
	try { std::rethrow_exception(error); } catch (const std::exception& e) { return e.what(); } catch (...) { return "?"; }
}
template <class E> bool is(std::exception_ptr error) {
	try { if (error) { std::rethrow_exception(error); } } catch (const E&) { return true; } catch (...) {}
	return false;
}

// What the disk keeps of the group, read past the Driver: the recovered consensus state (the
// checkpoint and every batch after it), the application image, and the journal's frontier.
struct Durable { RecoveredState state; std::string image; j::Frontier frontier; };

// A node: its host, one loop, its Driver and its application.
struct Node {
	NodeId id = 0;
	std::optional<Membership> founding;  // the founding roles its options carry
	fl::filesystem disk;
	std::uint64_t cut_from = 0, cut_after = std::numeric_limits<std::uint64_t>::max();
	void cut_at(std::uint64_t k) { cut_from = disk.mutations(); cut_after = k; disk.power_off_after(k - 1); }
	bool dead() const { return disk.mutations() - cut_from >= cut_after; }
	task::inline_scheduler scheduler;
	j::InlineCompletion io;
	std::unique_ptr<j::Host> host;
	Sink sink;
	std::unique_ptr<Driver<Sink>> driver;
	std::unique_ptr<task::cancel_source> stop, turns_stop;
	bool turns_done = true, driver_done = true;
	std::vector<std::string> applied, restored;
	std::optional<Index> applying;
	Index first = 0;  // the first index a Committed range delivered

	void boot(Cluster* c, std::uint64_t now);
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
	void resume_turns() {
		turns_stop = std::make_unique<task::cancel_source>();
		turns_done = false;
		task::spawn(task::scheduler_ref::of(scheduler), host->driver(0).run(j::completion_ref::of(io), turns_stop->token()), [this](std::exception_ptr) { turns_done = true; });
		run();
	}
	GroupOptions options() const {
		GroupOptions o;
		o.configuration.local = id; o.configuration.voters = {1, 2, 3};
		o.configuration.cluster[0] = 'F'; o.configuration.configuration[0] = 'C';
		o.founding = founding;
		o.admission = admission; o.limits = limits(); o.timing = timing; o.scheduling = WorkerLimits{16, 128};
		o.snapshots = SnapshotLimits{7, 1 << 20, 2};
		return o;
	}
	void open() { driver->open(group, options()); }
	j::Identity identity() const { return {'F', static_cast<char>('0' + id)}; }
	std::optional<Driver<Sink>::GroupState> state() const { return driver ? driver->state(group) : std::nullopt; }
	j::GroupStatus status() const { return host->status(group); }
	std::vector<std::string> names() { auto names = disk.list("host"); std::sort(names.begin(), names.end()); return names; }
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
	std::exception_ptr found(Capture capture = source(), Term at = term, task::cancel_token token = {}, bool* done = nullptr) {
		return call(driver->create_from_capture(group, identity(), std::move(capture), at, std::move(token)), done);
	}
	std::exception_ptr recover() {
		open();
		applied.clear(); applying.reset(); restored.clear();
		return call(driver->recover(group, [this](j::ArtifactReader& image) { applied = restored = decode_image(read_all(image)); }));
	}
	// The durable state, as a Worker's recover reads it, with no Driver holding the group.
	Durable durable() {
		const auto o = options();
		Durable result;
		Recovery recovery(o.configuration, o.limits, o.scheduling.retained);
		j::Store store(*host, group, admission);
		result.frontier = store.recover([&](auto sequence, auto bytes) { recovery.replay(sequence, bytes); },
			[&](const j::Frontier& selected, j::ArtifactReader& bundle, std::span<j::ArtifactReader> dependencies) {
				const auto bytes = read_all(bundle);
				auto decoded = decode_checkpoint(bytes, o.configuration, selected.base_sequence, selected.dependencies.at(0), o.limits, o.scheduling.retained);
				recovery.restore(std::move(decoded.state), decoded.storage_sequence);
				result.image = read_all(dependencies[0]);
			});
		result.state = recovery.finish(result.frontier.sequence);
		return result;
	}
};

struct Packet { NodeId from, to; Message body; };

struct Cluster {
	std::map<NodeId, Node> nodes;
	std::deque<Packet> network;
	std::uint64_t now = 1;
	explicit Cluster(std::set<NodeId> ids = {1, 2, 3}) {
		for (auto id : ids) { auto& n = nodes[id]; n.id = id; n.boot(this, now); }
	}
	~Cluster() { for (auto& [id, n] : nodes) { n.shut(); } }
	void round(std::uint64_t dt = 5) {
		now += dt;
		for (auto& [id, n] : nodes) { if (n.driver) { n.scheduler.advance(dt * ms); n.run(); } }
		for (std::size_t k = network.size(); k; --k) {
			auto p = std::move(network.front()); network.pop_front();
			auto found = nodes.find(p.to);
			if (found == nodes.end() || !found->second.driver) { continue; }
			found->second.driver->receive(group, Receive{p.from, std::move(p.body)});
			found->second.run();
		}
		for (auto& [id, n] : nodes) {
			if (n.driver && n.applying) { n.driver->applied(group, Applied{*n.applying}); n.applying.reset(); n.run(); }
		}
	}
	Node* leader() {
		for (auto& [id, n] : nodes) { auto s = n.state(); if (s && s->role == Role::Leader) { return &n; } }
		return nullptr;
	}
	template <class P> bool until(P done, int rounds = 4000) {
		for (int r = 0; r < rounds; ++r) { if (done()) { return true; } round(); }
		return done();
	}
};

void Node::boot(Cluster* c, std::uint64_t now) {
	host = std::make_unique<j::Host>(host_io(disk), j::Identity{'N', static_cast<char>('0' + id)}, j::HostOptions{1, turn_options});
	sink = Sink{c, this};
	scheduler.advance(now * ms - std::min(now * ms, scheduler.now()));
	driver = std::make_unique<Driver<Sink>>(Seams{task::scheduler_ref::of(scheduler), j::completion_ref::of(io), *host, 0, 31 + id}, sink);
	stop = std::make_unique<task::cancel_source>();
	driver_done = false;
	task::spawn(task::scheduler_ref::of(scheduler), driver->run(stop->token()), [this](std::exception_ptr) { driver_done = true; });
	resume_turns();
}

void Sink::operator()(GroupId, Send s) { if (cluster) { cluster->network.push_back({node->id, s.peer, std::move(s.message)}); } }
void Sink::operator()(GroupId, Committed c) {
	check(c.first == node->applied.size() + 1, "node " + std::to_string(node->id) + " gets the range after what it applied: " + std::to_string(c.first) + " after " + std::to_string(node->applied.size()));
	if (!node->first) { node->first = c.first; }
	for (auto& e : c.entries) { node->applied.push_back(e.payload); }
	node->applying = c.entries.back().index;
}

// The durable founding by value: hard state {term, no vote, commit through}, base (through,
// capture_term), no suffix, the bundle at storage sequence 1, the capture's bytes, and the
// configuration and roles from the options.
void check_whole(Node& n, const std::string& at) {
	const auto d = n.durable();
	const auto o = n.options();
	const auto& s = d.state;
	check(s.hard.term == term && !s.hard.voted_for && s.hard.commit_index == through, at + ": hard state {term, no vote, commit through}: term " + std::to_string(s.hard.term) + ", commit " + std::to_string(s.hard.commit_index));
	check(s.base_index == through && s.base_term == capture_term && s.applied_index == through && s.entries.empty(), at + ": base (through, the capture's term), no suffix: base " + std::to_string(s.base_index) + " term " + std::to_string(s.base_term));
	check(s.configuration == o.configuration && s.membership == o.founding, at + ": the configuration and founding roles from the options");
	check(d.frontier.version == 2 && d.frontier.base_sequence == 1 && d.frontier.checkpoint && d.frontier.dependencies.size() == 1, at + ": one checkpoint record at storage sequence 1, with the application as its dependency");
	check(d.image == source().image, at + ": the application artifact holds the capture's bytes");
}

// A1, by value and then by behavior.
void found() {
	// Durable state, for plain voters and for founding roles; read past the Driver after a halt.
	for (const bool roles : {false, true}) {
		const std::string at = roles ? "founding roles" : "plain voters";
		Cluster c({1});
		auto& n = c.nodes.at(1);
		if (roles) { n.founding = Membership{{{1, 1, MemberRole::Voter}, {2, 2, MemberRole::Voter}, {3, 3, MemberRole::Witness}}, 4}; }
		n.open();
		const auto error = n.found();
		check(!error, at + ": the group is founded: " + what(error));
		auto s = n.state();
		check(s && s->term == term && s->committed == through && s->applied == through && s->last == through && s->role == Role::Follower, at + ": the open group stands at the capture's boundary in term");
		n.halt();
		n.boot(&c, c.now);
		check(n.status() == j::GroupStatus::stored, at + ": the host stores the group");
		check_whole(n, at);
		check(!n.recover() && n.restored == source_entries(), at + ": the group recovers with the capture's image");
		s = n.state();
		check(s && s->term == term && s->committed == through, at + ": the recovered group stands at the capture's boundary in term");
		check(n.sink.fenced.empty(), at + ": never fenced");
	}
	// Three voters found from one capture; a leader campaigns at term + 1 and commits after it.
	Cluster c;
	for (auto& [id, n] : c.nodes) {
		n.open();
		n.applied = source_entries();  // the application holds the capture's state
		check(!n.found(), "node " + std::to_string(id) + " founds the group");
	}
	check(c.until([&] { return c.leader() != nullptr; }), "a leader is elected");
	auto* l = c.leader();
	if (!l) { return; }
	check(l->state()->term == term + 1, "the first campaign is at term + 1: " + std::to_string(l->state()->term));
	bool done = false; std::optional<Placement> placed;
	task::spawn(task::scheduler_ref::of(l->scheduler), l->driver->propose(group, "after"), [&](std::exception_ptr e, std::optional<Placement> p) { done = true; if (!e) { placed = p; } });
	l->run();
	c.until([&] { return done; });
	// The leader's term opens with its no-op at through + 1; the new entry follows it.
	check(placed && placed->index == through + 2 && placed->term == term + 1, "the new entry is placed at through + 2 in term + 1: " + (placed ? std::to_string(placed->index) + " term " + std::to_string(placed->term) : std::string("none")));
	c.until([&] { for (auto& [id, n] : c.nodes) { if (n.applied.size() < through + 2) { return false; } } return true; });
	for (auto& [id, n] : c.nodes) {
		check(n.first == through + 1 && n.applied.size() == through + 2 && n.applied.back() == "after", "node " + std::to_string(id) + " applies the new entry after the capture's state: first " + std::to_string(n.first) + ", applied " + std::to_string(n.applied.size()));
		check(n.state()->term == term + 1, "node " + std::to_string(id) + " is in term + 1");
		check(n.sink.fenced.empty(), "node " + std::to_string(id) + " never fences");
	}
	// Epoch 0: a capture at epoch 0 checkpoints; one at epoch 1 is stale.
	auto checkpoint = [&](std::uint64_t epoch) {
		Capture capture{encode_image(l->applied), 0, l->applied.size(), term + 1, epoch};
		bool finished = false; std::exception_ptr error;
		task::spawn(task::scheduler_ref::of(l->scheduler), l->driver->checkpoint(group, 1 << 20, std::move(capture)), [&](std::exception_ptr e, auto&&...) { finished = true; error = e; });
		l->run();
		c.until([&] { return finished; });
		return error;
	};
	check(is<rejected>(checkpoint(1)), "a capture at epoch 1 is stale: the founded group's epoch is 0");
	const auto published = checkpoint(0);
	check(!published, "a capture at epoch 0 checkpoints: " + what(published));
}

// A3: each refusal fails by name before any IO, and the disk is unchanged.
void refused() {
	{
		Cluster c({1});
		auto& n = c.nodes.at(1);
		n.open();
		auto before = n.names();
		auto error = n.found(source(), capture_term - 1);
		check(is<std::invalid_argument>(error) && what(error) == "the founding term is below the capture's", "a term below the capture's: " + what(error));
		check(n.names() == before && n.status() == j::GroupStatus::none, "a term below the capture's changes nothing on disk");
		task::cancel_source cancelled; cancelled.request();
		error = n.found(source(), term, cancelled.token());
		check(is<task::cancelled>(error), "a cancelled token: " + what(error));
		check(n.names() == before && n.status() == j::GroupStatus::none, "a cancelled token changes nothing on disk");
		check(!n.found(), "the same row then founds the group");
		check(is<exists>(n.found()), "a group this Driver opened exists");
		check(n.sink.fenced.empty(), "refusals never fence");
	}
	for (const bool closed : {false, true}) {
		const std::string at = closed ? "a closed group" : "a stored group";
		Cluster c({1});
		auto& n = c.nodes.at(1);
		n.open();
		// A founded group's last record is its checkpoint, so its close closes it into the table;
		// a created group's has batches past it, so it stays stored.
		check(!(closed ? n.found() : n.call(n.driver->create(group, n.identity()))), at + ": made");
		if (closed) { n.shut(); } else { n.halt(); }
		n.boot(&c, c.now);
		const auto status = n.status();
		check(status == (closed ? j::GroupStatus::closed : j::GroupStatus::stored), at + ": the host holds it: " + std::to_string(int(status)));
		const auto before = n.names();
		n.open();
		const auto error = n.found();
		check(is<exists>(error), at + " exists: " + what(error));
		check(n.names() == before && n.status() == status, at + ": the refusal changes nothing on disk");
	}
}

// A founding ended before its publication (a cancel, a capture's throw) leaves the group absent
// and its row fenced, with no Sink Fenced; the row closes and the id founds whole.
void abandoned() {
	for (const bool cancel : {true, false}) {
		const std::string at = cancel ? "a cancel mid-founding" : "a capture's throw mid-founding";
		Cluster c({1});
		auto& n = c.nodes.at(1);
		n.open();
		task::cancel_source source_token;
		auto capture = source();
		capture.on_read = [&](std::size_t read) {
			if (read != 2) { return; }
			if (cancel) { source_token.request(); } else { throw std::runtime_error("the capture failed"); }
		};
		bool done = false;
		const auto error = n.found(std::move(capture), term, source_token.token(), &done);
		check(done, at + ": the call ends");
		check(cancel ? is<task::cancelled>(error) : what(error) == "the capture failed", at + ": the call fails with it: " + what(error));
		check(n.sink.fenced.empty(), at + ": the Sink hears no Fenced: '" + n.sink.fenced + "'");
		const auto later = n.found();
		check(is<fenced>(later) && what(later) == (cancel ? "consensus: the founding was cancelled before its publication" : "consensus: the founding's capture failed before its publication"), at + ": the row stays fenced: " + what(later));
		check(!n.call(n.driver->close(group)), at + ": the row closes");
		check(n.status() == j::GroupStatus::none, at + ": the closed row leaves the group absent: " + std::to_string(int(n.status())));
		n.shut();
		n.boot(&c, c.now);
		check(n.status() == j::GroupStatus::none, at + ": the group is absent after a restart");
		n.open();
		check(!n.found(), at + ": the id then founds the group");
		check(n.files() == 2, at + ": only the founding's two artifacts are kept: " + std::to_string(n.files()));
		n.halt();
		n.boot(&c, c.now);
		check_whole(n, at);
	}
}

// A2: the disk loses power at its k-th operation from the founding's start, for every k (or
// every stride-th), each cut ended 18 ways: 16 crash seeds, the crash that keeps only what was
// synced, and the one that keeps everything written. The reopen finds the group absent or whole.
std::uint64_t stride = 1;
void cut() {
	std::uint64_t span = 0;
	{
		Cluster c({1});
		auto& n = c.nodes.at(1);
		n.open();
		const auto from = n.disk.mutations();
		check(!n.found(), "the uncut founding");
		span = n.disk.mutations() - from;
	}
	std::uint64_t cuts = 0, absent = 0, whole = 0;
	for (std::uint64_t k = 1; k <= span && !failures; k += stride) {
		for (int outcome = 0; outcome < 18 && !failures; ++outcome) {
			Cluster c({1});
			auto& n = c.nodes.at(1);
			n.open();
			n.cut_at(k);
			bool done = false;
			const auto error = n.found(source(), term, {}, &done);
			if (!n.dead()) { check(done && !error, "the founding finishes before operation " + std::to_string(k)); break; }
			++cuts;
			n.disk.power_off_after(0);
			n.halt();
			fl::crash_policy policy{};
			if (outcome == 16) { policy = {fl::epoch_pick::none, fl::name_pick::durable, fl::size_pick::durable, fl::sector_pick::old}; }
			if (outcome == 17) { policy = {fl::epoch_pick::all, fl::name_pick::all, fl::size_pick::current, fl::sector_pick::fresh}; }
			n.disk.crash(k * 7919 + 1 + static_cast<std::uint64_t>(outcome) * 104729, policy);
			n.boot(&c, c.now);
			const auto at = "a cut at operation " + std::to_string(k) + " (outcome " + std::to_string(outcome) + ")";
			const auto status = n.status();
			check(status == j::GroupStatus::none || status == j::GroupStatus::stored, at + " leaves the group absent or stored, not " + std::to_string(int(status)));
			if (status == j::GroupStatus::stored) {
				++whole;
				check_whole(n, at);
				const auto recovered = n.recover();
				check(!recovered && n.restored == source_entries(), at + " recovers the capture's image: " + what(recovered));
				const auto s = n.state();
				check(s && s->term == term && s->committed == through && s->last == through, at + " recovers the group at the capture's boundary in term");
			} else {
				++absent;
				n.open();
				const auto again = n.found();
				check(!again, at + ": the absent group founds again: " + what(again));
				check(n.files() == 2, at + ": only the new founding's two artifacts are kept: " + std::to_string(n.files()));
			}
		}
	}
	check(cuts > 0 && absent > 0 && whole > 0, "cuts land before the founding's commit point and after it");
	std::cerr << "cut: " << span << " operations, " << cuts << " cuts: " << absent << " absent, " << whole << " whole\n";
}

const std::map<std::string, void (*)()> cases{
	{"found", &found},
	{"refused", &refused},
	{"abandoned", &abandoned},
	{"cut", &cut},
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
	std::cout << checks << " found checks, " << failures << " failures\n";
	return failures ? 1 : 0;
}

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

// A learner's install flights (docs/mechanisms/snapshot-channel.md) through the Driver, at the
// default `Timing::snapshot_timeout` and on a loop clock an hour past zero, as a host's monotonic
// clock is: three nodes on faultfs disks with inline_schedulers, frames carried in process. Node 3
// is cut off while 1 and 2 commit and checkpoint past it; healed, it must install.
// `snapshot_first_flight_test [case]`:
//   first    the first flight installs: one SnapshotNeeded, node 3 answers the Begin, and its
//            state equals the leader's, well within one flight (A2)
//   gone     the first flight's frames to node 3 stop after its first Chunk: the flight ends at
//            snapshot_timeout and the leader's second flight installs (A3)
//   corrupt  the first flight's first Chunk reaches node 3 with a foreign envelope: node 3 closes
//            the session, the flight ends at snapshot_timeout and the second installs (A3)
//   lost     the flight's first Begin is lost: the leader sends it again a resend interval later
//            and the first flight installs
//   unanswered  node 3's Accepted to the first Begin is lost: the repeat is answered Accepted,
//            one reservation installs once; the Begin replayed after the install is answered with
//            the Result again
#include "consensus/driver.h"
#include "faultlab/faultfs.h"

#include <algorithm>
#include <cstring>
#include <deque>
#include <functional>
#include <iostream>
#include <map>
#include <set>
#include <string>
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
constexpr std::uint64_t flight = Timing{}.snapshot_timeout;  // the default flight length
constexpr Timing timing{20, 40, 100, 200, flight};
constexpr std::uint64_t uptime = 3'600'000;  // the loops' clock at boot, in ms
constexpr std::uint64_t resend = timing.rpc_timeout;  // the group's Begin resend, not the default's
const j::TurnLogOptions turn_options{64 * 1024, 1024, 1, 4, 4096};
const j::AdmissionLimits admission{{256u << 20, 8192}, {256 * 1024, 3}, {64u << 20, 4}, 32, 3};
constexpr std::uint32_t format = 7;

Limits limits() { Limits l; l.command_bytes = 1024; l.rpc_bytes = 4096; l.log_bytes = 64 * 1024; l.log_entries = 64; l.control_entries = 4; l.rpc_entries = 8; return l; }

// The application's state: the payloads it applied. Its image is their count-prefixed list and
// 150,000 bytes of filler, so a transfer spans three chunks.
constexpr std::size_t filler = 150000;
std::string encode_image(const std::vector<std::string>& applied) {
	std::string bytes(4, '\0');
	for (const auto& p : applied) { const auto n = static_cast<std::uint32_t>(p.size()); bytes.append(reinterpret_cast<const char*>(&n), 4); bytes += p; }
	const auto length = static_cast<std::uint32_t>(bytes.size() - 4);
	std::memcpy(bytes.data(), &length, 4);
	bytes.append(filler, 'f');
	return bytes;
}
std::vector<std::string> decode_image(std::string_view bytes) {
	std::vector<std::string> applied;
	std::uint32_t length = 0; std::memcpy(&length, bytes.data(), 4);
	check(bytes.size() == 4 + length + filler, "an image of its entries and the filler");
	bytes = bytes.substr(4, length);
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
TransferKind kind(const std::string& frame) { return static_cast<TransferKind>(static_cast<unsigned char>(frame.at(12))); }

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
	void operator()(GroupId, SnapshotNeeded);
	void operator()(GroupId, SnapshotTransmit) {}
	void operator()(GroupId, SnapshotReleased);
	void operator()(GroupId, Fenced f) { fenced = f.reason; }
	std::string fenced;
};
static_assert(sink<Sink>);

struct Node {
	NodeId id = 0;
	fl::filesystem disk;
	task::inline_scheduler scheduler;
	j::InlineCompletion io;
	std::unique_ptr<j::Host> host;
	Sink sink;
	std::unique_ptr<Driver<Sink>> driver;
	std::unique_ptr<task::cancel_source> stop;
	bool turns_done = true, driver_done = true;
	std::vector<std::string> applied;
	std::optional<Index> applying;
	std::optional<std::pair<Token, std::string>> validation;
	std::optional<Token> activation;
	std::vector<std::string> validated_image;
	int validations = 0, activations = 0;

	void boot(Cluster& c);
	void run() {
		std::size_t budget = 1'000'000;
		scheduler.run_until([&] { return --budget == 0; });
		if (!budget) { check(false, "node " + std::to_string(id) + "'s loop spins"); std::exit(1); }
	}
	void shut() {
		if (!driver) { return; }
		bool closed = false;
		task::spawn(task::scheduler_ref::of(scheduler), driver->close(group), [&](std::exception_ptr) { closed = true; });
		run();
		check(closed, "node " + std::to_string(id) + "'s group closes");
		stop->request(task::cancel_reason::shutdown);
		run();
		check(turns_done && driver_done, "node " + std::to_string(id) + "'s loop stops");
		driver.reset(); host.reset();
	}
	std::optional<Driver<Sink>::GroupState> state() const { return driver ? driver->state(group) : std::nullopt; }
};

struct Packet { NodeId from, to; std::variant<Message, std::string> body; };

// A flight as the leaders' Sinks saw it: when it was needed and how it was released.
struct Flight { NodeId leader; SnapshotKey key; std::uint64_t needed; std::optional<SnapshotReleaseReason> released; std::uint64_t ended = 0; };

struct Cluster {
	std::map<NodeId, Node> nodes;
	std::deque<Packet> network;
	std::set<NodeId> isolated;
	std::function<bool(Packet&)> tamper;  // true drops the packet; it may change it
	std::uint64_t now = uptime;
	std::vector<Flight> flights;  // to node 3
	std::map<TransferKind, int> to_three, from_three;  // transfer frames to and from node 3, by kind
	int accepted_by_last_credit = 0;  // node 3's Accepted delivered before its last Credit
	Cluster() {
		for (NodeId id = 1; id <= 3; ++id) { auto& n = nodes[id]; n.id = id; n.boot(*this); }
		for (auto& [id, n] : nodes) { create(n); }
	}
	~Cluster() { for (auto& [id, n] : nodes) { n.shut(); } }
	static GroupOptions options(NodeId local) {
		GroupOptions o;
		o.configuration.local = local; o.configuration.voters = {1, 2, 3};
		o.configuration.cluster[0] = 'F'; o.configuration.configuration[0] = 'F';
		o.admission = admission; o.limits = limits(); o.timing = timing; o.scheduling = WorkerLimits{16, 128};
		o.snapshots = SnapshotLimits{format, 1 << 20, 2};
		return o;
	}
	void create(Node& n) {
		n.driver->open(group, options(n.id));
		bool done = false; std::exception_ptr error;
		task::spawn(task::scheduler_ref::of(n.scheduler), n.driver->create(group, j::Identity{'F', static_cast<char>('0' + n.id)}), [&](std::exception_ptr e) { done = true; error = e; });
		n.run();
		check(done && !error, "node " + std::to_string(n.id) + " creates its group");
	}
	bool cut(NodeId from, NodeId to) const { return isolated.count(from) || isolated.count(to); }
	void round(std::uint64_t dt = 5) {
		now += dt;
		for (auto& [id, n] : nodes) { n.scheduler.advance(dt * ms); n.run(); }
		for (std::size_t k = network.size(); k; --k) {
			auto p = std::move(network.front()); network.pop_front();
			auto& to = nodes.at(p.to);
			if (cut(p.from, p.to) || !to.driver || (tamper && tamper(p))) { continue; }
			if (auto* m = std::get_if<Message>(&p.body)) { to.driver->receive(group, Receive{p.from, std::move(*m)}); }
			else {
				auto& frame = std::get<std::string>(p.body);
				if (p.to == 3) { ++to_three[kind(frame)]; }
				else if (p.from == 3) { ++from_three[kind(frame)]; if (kind(frame) == TransferKind::Credit) { accepted_by_last_credit = from_three[TransferKind::Accepted]; } }
				to.driver->transfer(group, p.from, std::move(frame));
			}
			to.run();
		}
		for (auto& [id, n] : nodes) { answer(n); }
	}
	void answer(Node& n) {
		if (n.applying) { n.driver->applied(group, Applied{*n.applying}); n.applying.reset(); n.run(); }
		if (n.validation) {
			auto [token, bytes] = *std::exchange(n.validation, std::nullopt);
			n.validated_image = decode_image(bytes); n.driver->validated(group, token); n.run();
		}
		if (n.activation) { n.driver->activated(group, *std::exchange(n.activation, std::nullopt)); n.run(); }
	}
	Node* leader() {
		for (auto& [id, n] : nodes) { auto s = n.state(); if (s && s->role == Role::Leader && !isolated.count(id)) { return &n; } }
		return nullptr;
	}
	template <class P> bool until(P done, std::uint64_t within, std::uint64_t dt = 5) {
		for (const auto end = now + within; now < end; round(dt)) { if (done()) { return true; } }
		return done();
	}
	Placement commit(const std::string& command) {
		std::optional<Placement> placed;
		for (int attempt = 0; attempt < 20 && !placed; ++attempt) {
			until([&] { return leader() != nullptr; }, 20000);
			auto* l = leader();
			if (!l) { continue; }
			bool done = false;
			task::spawn(task::scheduler_ref::of(l->scheduler), l->driver->propose(group, command), [&](std::exception_ptr e, std::optional<Placement> p) { done = true; if (!e) { placed = p; } });
			l->run();
			until([&] { return done; }, 20000);
		}
		check(placed.has_value(), "the leader places " + command);
		if (!placed) { return {}; }
		until([&] {
			for (auto& [id, n] : nodes) { if (!isolated.count(id) && n.applied.size() < placed->index) { return false; } }
			return true;
		}, 20000);
		return *placed;
	}
	bool checkpoint(Node& n) {
		bool done = false; std::exception_ptr error;
		const Index through = n.applied.size();
		task::spawn(task::scheduler_ref::of(n.scheduler), n.driver->checkpoint(group, 1 << 20, Capture{encode_image(n.applied), 0, through, terms.at(through)}),
			[&](std::exception_ptr e, std::optional<CheckpointPublished>) { done = true; error = e; });
		n.run();
		until([&] { return done; }, 20000);
		return done && !error;
	}
	std::map<Index, Term> terms;
};

void Node::boot(Cluster& c) {
	const auto ref = task::scheduler_ref::of(scheduler);
	disk.make_directory("host");
	host = std::make_unique<j::Host>(std::make_shared<fl::io>(disk, "host"), j::Identity{'N', static_cast<char>('0' + id)}, j::HostOptions{1, turn_options});
	sink = Sink{&c, this};
	scheduler.advance(c.now * ms);
	driver = std::make_unique<Driver<Sink>>(Seams{ref, j::completion_ref::of(io), *host, 0, 31 + id}, sink);
	stop = std::make_unique<task::cancel_source>();
	turns_done = driver_done = false;
	task::spawn(ref, host->driver(0).run(j::completion_ref::of(io), stop->token()), [this](std::exception_ptr) { turns_done = true; });
	task::spawn(ref, driver->run(stop->token()), [this](std::exception_ptr) { driver_done = true; });
	run();
}

void Sink::operator()(GroupId, Send s) { cluster->network.push_back({node->id, s.peer, std::move(s.message)}); }
void Sink::operator()(GroupId, SendTransfer t) { cluster->network.push_back({node->id, t.peer, std::move(t.frame)}); }
void Sink::operator()(GroupId, Committed c) {
	check(c.first == node->applied.size() + 1, "node " + std::to_string(node->id) + " gets the range after what it applied");
	for (auto& e : c.entries) { node->applied.push_back(e.payload); cluster->terms[e.index] = e.term; }
	node->applying = c.entries.back().index;
}
void Sink::operator()(GroupId, ValidateImage v) { ++node->validations; node->validation.emplace(v.token, read_all(v.image)); }
void Sink::operator()(GroupId, ActivateImage a) {
	++node->activations;
	auto image = decode_image(read_all(a.image));
	check(image.size() == a.boundary.index, "the activated image holds the state through its boundary");
	check(image == node->validated_image, "the activated image is the one validated");
	node->applied = std::move(image);
	node->activation = a.token;
}
void Sink::operator()(GroupId, SnapshotNeeded n) { if (n.peer == 3) { cluster->flights.push_back({node->id, n.key, cluster->now}); } }
void Sink::operator()(GroupId, SnapshotReleased r) {
	for (auto& f : cluster->flights) { if (f.leader == node->id && f.key == r.key && !f.released) { f.released = r.reason; f.ended = cluster->now; } }
}

// Commits, cuts node 3 off, commits and checkpoints past it on 1 and 2: node 3 is behind the
// leader's checkpoint, which compacted the log it would need. Returns the checkpoint's boundary.
Index lag(Cluster& c) {
	for (int k = 0; k < 3; ++k) { c.commit("before" + std::to_string(k)); }
	check(c.checkpoint(c.nodes.at(3)), "node 3 checkpoints before it is cut off");
	c.isolated.insert(3);
	for (int k = 0; k < 12; ++k) { c.commit("during" + std::to_string(k)); }
	auto* l = c.leader();
	check(l && l->id != 3, "a leader among 1 and 2");
	if (!l) { return 0; }
	for (auto& [id, n] : c.nodes) { if (id != 3) { check(c.checkpoint(n), "node " + std::to_string(id) + " checkpoints"); } }
	check(c.nodes.at(3).applied.size() < l->applied.size(), "node 3 is behind the checkpoint");
	return l->applied.size();
}

// Node 3's state, by value, against the leader's: the checkpoint's entries, then one past it.
void installed_state(Cluster& c, Index boundary, const std::string& name) {
	auto& three = c.nodes.at(3);
	check(three.validations == three.activations && three.activations == 1, name + ": one validation, one activation: " + std::to_string(three.validations) + ", " + std::to_string(three.activations));
	check(three.validated_image.size() == boundary && three.validated_image.back() == "during11", name + ": the installed image holds the checkpoint's entries through during11");
	const auto placed = c.commit("after");
	auto* l = c.leader();
	check(l && three.applied == l->applied, name + ": node 3's state equals the leader's");
	check(three.applied.size() == placed.index && three.applied.back() == "after", name + ": node 3 applies past the boundary");
	check(three.sink.fenced.empty(), name + ": node 3 never fences");
}

void first() {
	Cluster c;
	const Index boundary = lag(c);
	auto& three = c.nodes.at(3);
	c.isolated.clear();
	const auto healed = c.now;
	const bool installed = c.until([&] { return three.activations > 0; }, flight / 2);
	std::cerr << "first: " << c.flights.size() << " flight(s), Begin " << c.to_three[TransferKind::Begin] << ", Accepted " << c.from_three[TransferKind::Accepted]
		<< ", Result " << c.from_three[TransferKind::Result] << ", installed " << installed << " after " << c.now - healed << " ms\n";
	check(installed, "node 3 installs within half a flight of the heal");
	installed_state(c, boundary, "first");
	check(c.flights.size() == 1 && c.flights[0].released == SnapshotReleaseReason::Installed, "one flight, released Installed");
	// One Accepted answers the Begin; past the final Credit node 3 repeats it as its install moves
	// (snapshot-progress.md), never before.
	const auto accepted = c.from_three[TransferKind::Accepted], before = c.accepted_by_last_credit;
	check(c.to_three[TransferKind::Begin] == 1 && c.from_three[TransferKind::Result] == 1, "node 3 answers its one Begin with a Result: Result " + std::to_string(c.from_three[TransferKind::Result]));
	check(before == 1 && accepted > before, "node 3 sends one Accepted until its final Credit and repeats it after: " + std::to_string(before) + " before, " + std::to_string(accepted - before) + " after");
}

// A first flight that fails: `tamper` acts on its frames to node 3. The flight ends at the flight
// length, by the leader's clock, and the second installs.
void failed(const std::string& name, std::function<bool(Packet&, int)> tamper) {
	Cluster c;
	const Index boundary = lag(c);
	auto& three = c.nodes.at(3);
	int frames = 0;
	c.tamper = [&](Packet& p) { return p.to == 3 && std::holds_alternative<std::string>(p.body) && c.flights.size() == 1 && tamper(p, ++frames); };
	c.isolated.clear();
	check(c.until([&] { return c.flights.size() >= 2; }, flight + 5000, 20), name + ": the leader starts a second flight");
	check(three.activations == 0, name + ": the first flight installs nothing");
	check(c.until([&] { return three.activations > 0; }, flight / 2), name + ": the second flight installs");
	std::cerr << name << ": " << c.flights.size() << " flights, the first released after " << (c.flights[0].ended - c.flights[0].needed) << " ms, the second needed "
		<< (c.flights.size() > 1 ? c.flights[1].needed - c.flights[0].needed : 0) << " ms after the first\n";
	installed_state(c, boundary, name);
	check(c.flights.size() == 2, name + ": two flights");
	if (c.flights.size() != 2) { return; }
	const auto& one = c.flights[0];
	check(one.released == SnapshotReleaseReason::TimedOut, name + ": the first flight ends TimedOut");
	check(one.ended - one.needed >= flight && one.ended - one.needed <= flight + 1000, name + ": at the flight length: " + std::to_string(one.ended - one.needed) + " ms");
	check(c.flights[1].released == SnapshotReleaseReason::Installed, name + ": the second flight is released Installed");
}

void gone() { failed("gone", [](Packet&, int frame) { return frame > 2; }); }  // Begin and the first Chunk arrive

// A first flight that loses one transfer frame, `drops` of kind `lost` to or from node 3: the Begin
// goes again each resend interval until Accepted, so the first flight installs within a few.
void resent(const std::string& name, TransferKind lost, bool to_three) {
	Cluster c;
	const Index boundary = lag(c);
	auto& three = c.nodes.at(3);
	int dropped = 0; std::optional<Packet> begin;
	c.tamper = [&](Packet& p) {
		auto* frame = std::get_if<std::string>(&p.body); if (!frame) { return false; }
		if (p.to == 3 && kind(*frame) == TransferKind::Begin && !begin) { begin = p; }
		if ((to_three ? p.to : p.from) != 3 || kind(*frame) != lost || dropped) { return false; }
		++dropped; return true;
	};
	c.isolated.clear();
	const auto healed = c.now;
	const bool installed = c.until([&] { return three.activations > 0; }, flight / 2);
	const auto took = c.now - healed;
	c.until([&] { return c.flights.size() == 1 && c.flights[0].released; }, 1000);  // the Result follows the activation
	std::cerr << name << ": " << c.flights.size() << " flight(s), Begin " << c.to_three[TransferKind::Begin] << ", Accepted " << c.from_three[TransferKind::Accepted]
		<< " (" << c.accepted_by_last_credit << " by the last Credit), Result " << c.from_three[TransferKind::Result] << ", installed " << installed << " after " << took << " ms\n";
	check(dropped == 1, name + ": one frame is lost");
	check(installed && took <= 4 * resend, name + ": node 3 installs within four resend intervals of the heal, not a flight: " + std::to_string(took) + " ms");
	check(c.flights.size() == 1 && c.flights[0].released == SnapshotReleaseReason::Installed, name + ": one flight, released Installed");
	// Each Begin that arrives is answered Accepted once; the leader stops once one reaches it.
	const int begins = c.to_three[TransferKind::Begin] + (lost == TransferKind::Begin);
	check(begins == 2, name + ": the Begin goes twice: " + std::to_string(begins));
	check(c.accepted_by_last_credit + (lost == TransferKind::Accepted) == c.to_three[TransferKind::Begin], name + ": an Accepted for each Begin node 3 took, until its final Credit: " + std::to_string(c.accepted_by_last_credit));
	check(c.from_three[TransferKind::Result] == 1, name + ": one Result");
	if (lost == TransferKind::Accepted && begin) {
		// The first Begin replayed after the install: its key completed, node 3 answers the Result again.
		c.tamper = nullptr; c.network.push_back(*begin);
		c.until([&] { return c.from_three[TransferKind::Result] > 1; }, 1000);
		check(c.from_three[TransferKind::Result] == 2 && c.to_three[TransferKind::Begin] == 3, name + ": the replayed Begin is answered with the Result again: " + std::to_string(c.from_three[TransferKind::Result]));
	}
	installed_state(c, boundary, name);
	check(c.flights.size() == 1, name + ": still one flight");
}

void lost() { resent("lost", TransferKind::Begin, true); }
void unanswered() { resent("unanswered", TransferKind::Accepted, false); }
void corrupt() {
	failed("corrupt", [](Packet& p, int) {
		auto& frame = std::get<std::string>(p.body);
		if (kind(frame) == TransferKind::Chunk) { frame[16] ^= 0x5a; }  // the envelope's cluster: an unbound session
		return false;
	});
}

const std::map<std::string, void (*)()> cases{{"first", &first}, {"gone", &gone}, {"corrupt", &corrupt}, {"lost", &lost}, {"unanswered", &unanswered}};

}  // namespace

int main(int argc, char** argv) {
	if (argc > 1) {
		auto found = cases.find(argv[1]);
		if (found == cases.end()) { std::cerr << "unknown case " << argv[1] << '\n'; return 2; }
		found->second();
	} else {
		for (const auto& [name, run] : cases) { std::cerr << "case " << name << '\n'; run(); }
	}
	std::cout << checks << " first-flight checks, " << failures << " failures\n";
	return failures ? 1 : 0;
}

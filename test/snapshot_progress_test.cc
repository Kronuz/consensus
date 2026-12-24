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

// A snapshot flight's timeout measures lack of progress (docs/mechanisms/snapshot-progress.md),
// through the Driver: three nodes on faultfs disks with inline_schedulers, frames carried in
// process, the image 25 chunks. Node 3 is cut off while 1 and 2 commit and checkpoint past it;
// healed, it installs. The leader's Chunk frames to node 3 pass one per `period`.
// `snapshot_progress_test [case]`:
//   steady   at one chunk per 250 ms the transfer takes over 3x snapshot_timeout: one flight,
//            released Installed, none TimedOut (A1)
//   stalled  node 3's Credits stop after the fourth: the leader's flight ends TimedOut within
//            one tick of snapshot_timeout after the last, and its second flight installs (A2)
//   silent   the leader's Chunks stop reaching node 3 after the fourth: the flight ends TimedOut
//            at snapshot_timeout after the last Credit, node 3 drops its reception within a
//            tick of snapshot_timeout after its last Chunk, and the second flight installs (A2)
//   answering node 3's application takes 0.75x snapshot_timeout to validate the image and as
//            long to activate it, past snapshot_timeout after the final Credit: the receiver's
//            repeated Accepted keeps the one flight, released Installed, none TimedOut
//   step-readback, step-storage  past its final Chunk, node 3's storage steps of one kind wait on
//            the loop's clock: each 64 KiB read back 150 ms (25 of them), or each other storage
//            step (the seals, the verification's open, the bundle's, the publication) 0.6x
//            snapshot_timeout. The install outlasts snapshot_timeout, each step within it: one
//            flight, released Installed, node 3 at the leader's boundary, term and image bytes,
//            node 3's Accepted exactly one for the Begin and one per install step
//   over-validate, over-activate  past the final Credit, node 3's validation (or activation)
//            answer alone waits 1.5x snapshot_timeout: no step moves the install, so the flight
//            ends TimedOut snapshot_timeout after node 3's last Accepted, within a tick; node 3
//            then installs, at the leader's boundary, term and image bytes. No end within 3x
//            snapshot_timeout of that Accepted, or node 3 sending over 500, ends the case on a FAIL
#include "consensus/driver.h"
#include "faultlab/faultfs.h"

#include <algorithm>
#include <chrono>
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
constexpr GroupId group = 44;
constexpr std::uint64_t flight = 2000;  // snapshot_timeout, in ms
constexpr std::uint64_t dt = 5;         // a round: every node's loop advances and runs once
constexpr Timing timing{20, 40, 100, 200, flight};
constexpr std::uint64_t uptime = 3'600'000;  // the loops' clock at boot, in ms
const j::TurnLogOptions turn_options{64 * 1024, 1024, 1, 4, 4096};
const j::AdmissionLimits admission{{256u << 20, 8192}, {256 * 1024, 3}, {64u << 20, 4}, 32, 3};
constexpr std::uint32_t format = 7;
constexpr std::uint64_t image_cap = 4 << 20;

Limits limits() { Limits l; l.command_bytes = 1024; l.rpc_bytes = 4096; l.log_bytes = 64 * 1024; l.log_entries = 64; l.control_entries = 4; l.rpc_entries = 8; return l; }

// The application's state: the payloads it applied. Its image is their count-prefixed list and
// 24 chunks of filler, so a transfer spans 25 chunks.
constexpr std::size_t filler = 24 * 65536;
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

// The Driver's storage, inline, but an operation `delay` names first waits that many ms of the
// loop's clock: a step made slow (step-readback, step-storage).
struct SlowedCompletion {
	j::InlineCompletion inline_io;
	std::function<std::uint64_t(const j::IOOperation&)> delay;
	task::task<void> run(std::shared_ptr<j::IOOperation> operation, task::cancel_token token = {}) {
		if (const auto wait = delay ? delay(*operation) : 0) {
			if (!co_await task::sleep_for(std::chrono::milliseconds(wait), token)) { throw task::cancelled{}; }
		}
		co_await inline_io.run(std::move(operation), std::move(token));
	}
};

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
	SlowedCompletion storage;  // the Driver's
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
	std::string validated_bytes;
	LogBoundary activated_boundary{};
	int validations = 0, activations = 0;
	std::uint64_t activated = 0;  // the cluster's clock at the first ActivateImage
	// The application answers ValidateImage `hold` ms after it is asked, ActivateImage `hold` plus
	// `activation_hold` ms.
	std::uint64_t hold = 0, activation_hold = 0, asked_validation = 0, asked_activation = 0, answered = 0;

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
	std::map<TransferKind, int> to_three, from_three;  // transfer frames delivered to and from node 3, by kind
	std::uint64_t first_chunk = 0, last_chunk = 0, last_credit = 0, last_accepted = 0;  // when node 3 got its first and last Chunk, and the leader its last Credit and Accepted
	std::uint64_t received = 0, unreceived = 0;  // when node 3 first held a reception, and first held none after it
	bool final_to_three = false;  // node 3 got its final Chunk
	// The Chunk frames to node 3 wait here and pass one per `period` ms (0: unthrottled).
	std::uint64_t period = 0, next_chunk = 0;
	std::deque<Packet> slow;
	// Past `repeat_cap` Accepted sent by node 3 (0: no cap), `repeating` is a FAIL line and the case
	// ends: node 3's loop repeating without a step never idles, so the cluster's clock stands still.
	int sent_accepted = 0, repeat_cap = 0;
	std::string repeating;
	Cluster() {
		for (NodeId id = 1; id <= 3; ++id) { auto& n = nodes[id]; n.id = id; n.boot(*this); }
		for (auto& [id, n] : nodes) { create(n); }
	}
	~Cluster() { for (auto& [id, n] : nodes) { n.shut(); } }
	static GroupOptions options(NodeId local) {
		GroupOptions o;
		o.configuration.local = local; o.configuration.voters = {1, 2, 3};
		o.configuration.cluster[0] = 'P'; o.configuration.configuration[0] = 'P';
		o.admission = admission; o.limits = limits(); o.timing = timing; o.scheduling = WorkerLimits{16, 128};
		o.snapshots = SnapshotLimits{format, image_cap, 2};
		return o;
	}
	void create(Node& n) {
		n.driver->open(group, options(n.id));
		bool done = false; std::exception_ptr error;
		task::spawn(task::scheduler_ref::of(n.scheduler), n.driver->create(group, j::Identity{'P', static_cast<char>('0' + n.id)}), [&](std::exception_ptr e) { done = true; error = e; });
		n.run();
		check(done && !error, "node " + std::to_string(n.id) + " creates its group");
	}
	bool cut(NodeId from, NodeId to) const { return isolated.count(from) || isolated.count(to); }
	static bool chunk_to_three(const Packet& p) { auto* frame = std::get_if<std::string>(&p.body); return p.to == 3 && frame && kind(*frame) == TransferKind::Chunk; }
	void deliver(Packet p) {
		auto& to = nodes.at(p.to);
		if (cut(p.from, p.to) || !to.driver || (tamper && tamper(p))) { return; }
		if (auto* m = std::get_if<Message>(&p.body)) { to.driver->receive(group, Receive{p.from, std::move(*m)}); }
		else {
			auto& frame = std::get<std::string>(p.body);
			const auto k = kind(frame);
			if (p.to == 3) { ++to_three[k]; if (k == TransferKind::Chunk) { last_chunk = now; if (!first_chunk) { first_chunk = now; } final_to_three |= frame.at(transfer_header_bytes + 20) != 0; } }
			else if (p.from == 3) { ++from_three[k]; if (k == TransferKind::Credit) { last_credit = now; } if (k == TransferKind::Accepted) { last_accepted = now; } }
			to.driver->transfer(group, p.from, std::move(frame));
		}
		to.run();
	}
	void round() {
		now += dt;
		for (auto& [id, n] : nodes) { n.scheduler.advance(dt * ms); n.run(); }
		for (std::size_t k = network.size(); k; --k) {
			auto p = std::move(network.front()); network.pop_front();
			if (period && chunk_to_three(p)) { slow.push_back(std::move(p)); continue; }
			deliver(std::move(p));
		}
		if (!slow.empty() && now >= next_chunk) { auto p = std::move(slow.front()); slow.pop_front(); next_chunk = now + period; deliver(std::move(p)); }
		for (auto& [id, n] : nodes) { answer(n); }
		if (auto s = nodes.at(3).state()) {
			if (s->receiving && !received) { received = now; }
			else if (!s->receiving && received && !unreceived) { unreceived = now; }
		}
	}
	void answer(Node& n) {
		if (n.applying) { n.driver->applied(group, Applied{*n.applying}); n.applying.reset(); n.run(); }
		if (n.validation && now >= n.asked_validation + n.hold) {
			auto [token, bytes] = *std::exchange(n.validation, std::nullopt);
			n.validated_image = decode_image(bytes); n.driver->validated(group, token); n.run();
		}
		if (n.activation && now >= n.asked_activation + n.hold + n.activation_hold) { n.answered = now; n.driver->activated(group, *std::exchange(n.activation, std::nullopt)); n.run(); }
	}
	Node* leader() {
		for (auto& [id, n] : nodes) { auto s = n.state(); if (s && s->role == Role::Leader && !isolated.count(id)) { return &n; } }
		return nullptr;
	}
	template <class P> bool until(P done, std::uint64_t within) {
		for (const auto end = now + within; now < end; round()) { if (done()) { return true; } }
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
		task::spawn(task::scheduler_ref::of(n.scheduler), n.driver->checkpoint(group, image_cap, Capture{encode_image(n.applied), 0, through, terms.at(through)}),
			[&](std::exception_ptr e, std::optional<CheckpointPublished>) { done = true; error = e; });
		n.run();
		until([&] { return done; }, 20000);
		return done && !error;
	}
	int timed_out() const { return static_cast<int>(std::count_if(flights.begin(), flights.end(), [](const Flight& f) { return f.released == SnapshotReleaseReason::TimedOut; })); }
	std::map<Index, Term> terms;
};

void Node::boot(Cluster& c) {
	const auto ref = task::scheduler_ref::of(scheduler);
	disk.make_directory("host");
	host = std::make_unique<j::Host>(std::make_shared<fl::io>(disk, "host"), j::Identity{'Q', static_cast<char>('0' + id)}, j::HostOptions{1, turn_options});
	sink = Sink{&c, this};
	scheduler.advance(c.now * ms);
	driver = std::make_unique<Driver<Sink>>(Seams{ref, j::completion_ref::of(storage), *host, 0, 41 + id}, sink);
	stop = std::make_unique<task::cancel_source>();
	turns_done = driver_done = false;
	task::spawn(ref, host->driver(0).run(j::completion_ref::of(io), stop->token()), [this](std::exception_ptr) { turns_done = true; });
	task::spawn(ref, driver->run(stop->token()), [this](std::exception_ptr) { driver_done = true; });
	run();
}

void Sink::operator()(GroupId, Send s) { cluster->network.push_back({node->id, s.peer, std::move(s.message)}); }
void Sink::operator()(GroupId, SendTransfer t) {
	if (node->id == 3 && kind(t.frame) == TransferKind::Accepted) { ++cluster->sent_accepted; }
	if (cluster->repeat_cap && cluster->sent_accepted > cluster->repeat_cap) {
		check(false, cluster->repeating + ": node 3 sent " + std::to_string(cluster->sent_accepted) + " Accepted, " + std::to_string(cluster->now - cluster->last_accepted) + " ms after its last delivered");
		std::exit(1);
	}
	cluster->network.push_back({node->id, t.peer, std::move(t.frame)});
}
void Sink::operator()(GroupId, Committed c) {
	check(c.first == node->applied.size() + 1, "node " + std::to_string(node->id) + " gets the range after what it applied");
	for (auto& e : c.entries) { node->applied.push_back(e.payload); cluster->terms[e.index] = e.term; }
	node->applying = c.entries.back().index;
}
void Sink::operator()(GroupId, ValidateImage v) { ++node->validations; node->asked_validation = cluster->now; node->validation.emplace(v.token, read_all(v.image)); node->validated_bytes = node->validation->second; }
void Sink::operator()(GroupId, ActivateImage a) {
	if (!node->activations++) { node->activated = cluster->now; }
	node->asked_activation = cluster->now; node->activated_boundary = a.boundary;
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
	check(three.validated_image.size() == boundary && !three.validated_image.empty() && three.validated_image.back() == "during11", name + ": the installed image holds the checkpoint's entries through during11");
	const auto placed = c.commit("after");
	auto* l = c.leader();
	check(l && three.applied == l->applied, name + ": node 3's state equals the leader's");
	check(three.applied.size() == placed.index && !three.applied.empty() && three.applied.back() == "after", name + ": node 3 applies past the boundary");
	check(three.sink.fenced.empty(), name + ": node 3 never fences");
}

void steady() {
	Cluster c;
	const Index boundary = lag(c);
	auto& three = c.nodes.at(3);
	c.period = 250;
	c.isolated.clear();
	const bool installed = c.until([&] { return three.activations > 0; }, 8 * flight);
	const auto took = installed ? three.activated - c.first_chunk : 0;
	std::cerr << "steady: " << c.flights.size() << " flight(s), " << c.timed_out() << " timed out, Chunks " << c.to_three[TransferKind::Chunk] << ", Credits " << c.from_three[TransferKind::Credit]
		<< ", installed " << installed << ", the transfer took " << took << " ms\n";
	check(installed, "steady: node 3 installs");
	check(took >= 3 * flight, "steady: the transfer takes at least 3x snapshot_timeout: " + std::to_string(took) + " ms");
	check(c.timed_out() == 0, "steady: no flight ends TimedOut");
	check(c.to_three[TransferKind::Begin] == 1, "steady: one Begin");
	installed_state(c, boundary, "steady");  // the Result reaches the leader meanwhile
	check(c.flights.size() == 1 && c.flights[0].released == SnapshotReleaseReason::Installed, "steady: one flight, released Installed");
	check(c.timed_out() == 0, "steady: still none TimedOut");
}

// The first flight stalls mid-transfer: past the fourth, its Credits from node 3 (or its Chunks to it) drop. The
// leader releases it TimedOut snapshot_timeout after its last Credit, and the second installs.
void stall(const std::string& name, bool credits_stop) {
	Cluster c;
	const Index boundary = lag(c);
	auto& three = c.nodes.at(3);
	c.period = 100;
	int passed = 0;
	c.tamper = [&](Packet& p) {
		auto* frame = std::get_if<std::string>(&p.body);
		const bool stops = credits_stop ? p.from == 3 && frame && kind(*frame) == TransferKind::Credit : Cluster::chunk_to_three(p);
		return stops && c.flights.size() == 1 && !c.flights[0].released && ++passed > 4;
	};
	c.isolated.clear();
	check(c.until([&] { return !c.flights.empty() && c.flights[0].released; }, 3 * flight), name + ": the first flight ends");
	check(three.activations == 0, name + ": the first flight installs nothing");
	const auto credits = c.from_three[TransferKind::Credit];
	check(credits >= 4 && credits < 25, name + ": the flight stalls mid-transfer: " + std::to_string(credits) + " Credits");
	if (c.flights.empty()) { return; }
	const auto& one = c.flights[0];
	const auto stalled = one.released ? one.ended - c.last_credit : 0;
	std::cerr << name << ": " << credits << " Credits, the first flight released " << (one.released ? int(*one.released) : -1);
	if (one.released) { std::cerr << ", " << stalled << " ms after the last Credit"; }
	std::cerr << "\n";
	check(one.released == SnapshotReleaseReason::TimedOut, name + ": the first flight ends TimedOut");
	check(stalled >= flight && stalled <= flight + dt, name + ": snapshot_timeout after its last Credit, within a tick: " + std::to_string(stalled) + " ms");
	if (!credits_stop) {
		const auto dropped = c.unreceived ? c.unreceived - c.last_chunk : 0;
		std::cerr << name << ": node 3 drops its reception " << dropped << " ms after its last Chunk\n";
		check(c.unreceived && dropped >= flight && dropped <= flight + dt, name + ": node 3 drops its reception snapshot_timeout after its last Chunk, within a tick: " + std::to_string(dropped) + " ms");
	}
	check(c.until([&] { return three.activations > 0; }, 4 * flight), name + ": the second flight installs");
	installed_state(c, boundary, name);
	check(c.flights.size() == 2 && c.flights[1].released == SnapshotReleaseReason::Installed, name + ": two flights, the second released Installed");
}

// Node 3's application takes 3/4 of snapshot_timeout to validate and as long to activate: past the
// final Credit the install outlasts the timeout, each step within it.
void answering() {
	Cluster c;
	const Index boundary = lag(c);
	auto& three = c.nodes.at(3);
	three.hold = 3 * flight / 4;
	c.isolated.clear();
	const bool answered = c.until([&] { return three.answered > 0; }, 8 * flight);
	const auto took = answered ? three.answered - c.last_credit : 0;
	const bool released = c.until([&] { return !c.flights.empty() && c.flights[0].released; }, flight);
	std::cerr << "answering: " << c.flights.size() << " flight(s), " << c.timed_out() << " timed out, Accepted " << c.from_three[TransferKind::Accepted]
		<< ", validation and activation answered " << took << " ms after the final Credit\n";
	check(answered, "answering: node 3's application answers its activation");
	check(took >= flight, "answering: the install takes at least snapshot_timeout past the final Credit: " + std::to_string(took) + " ms");
	check(c.timed_out() == 0, "answering: no flight ends TimedOut");
	check(c.to_three[TransferKind::Begin] == 1, "answering: one Begin");
	check(released && c.flights.size() == 1 && c.flights[0].released == SnapshotReleaseReason::Installed, "answering: one flight, released Installed");
	installed_state(c, boundary, "answering");
}

// Past node 3's final Chunk, its storage steps of one kind each wait `wait` ms: together they
// outlast snapshot_timeout, each within it. Each step moves the install, so the one flight holds.
void step(const std::string& name, bool readback) {
	Cluster c;
	const Index boundary = lag(c);
	auto* l = c.leader();
	if (!l) { check(false, name + ": a leader"); return; }
	const auto image = encode_image(std::vector<std::string>(l->applied.begin(), l->applied.begin() + static_cast<std::ptrdiff_t>(boundary)));
	auto& three = c.nodes.at(3);
	const std::uint64_t wait = readback ? 150 : 3 * flight / 5;
	int slowed = 0;
	three.storage.delay = [&](const j::IOOperation& operation) -> std::uint64_t {
		const bool read = dynamic_cast<const j::ArtifactRead*>(&operation) != nullptr;
		const bool other = dynamic_cast<const j::StoreArtifactOperation*>(&operation) || dynamic_cast<const j::ArtifactOpen*>(&operation) || dynamic_cast<const j::StorePublication*>(&operation);
		if (!c.final_to_three || (readback ? !read : !other)) { return 0; }
		++slowed; return wait;
	};
	c.isolated.clear();
	const bool answered = c.until([&] { return three.answered > 0; }, 12 * flight);
	const auto took = answered ? three.answered - c.last_credit : 0;
	const bool released = c.until([&] { return !c.flights.empty() && c.flights[0].released; }, flight);
	three.storage.delay = nullptr;
	std::cerr << name << ": " << slowed << " step(s) slowed " << wait << " ms, " << c.flights.size() << " flight(s), " << c.timed_out() << " timed out, Accepted " << c.from_three[TransferKind::Accepted]
		<< ", installed " << took << " ms after the final Credit\n";
	check(answered, name + ": node 3 installs");
	check(slowed >= (readback ? 25 : 6), name + ": the install's steps of the kind wait: " + std::to_string(slowed));
	// One Accepted for the Begin, then one per install step past the final Chunk: the last chunk's
	// write, the application's seal, the verification's open, a read back per 64 KiB, its end; the
	// cutover, the bundle's encoding, begin, chunk and seal, the publication.
	const int reads = static_cast<int>((image.size() + 65535) / 65536), steps = 4 + reads + 6;
	const int accepted = c.from_three[TransferKind::Accepted];
	check(accepted == 1 + steps, name + ": node 3's Accepted, one for the Begin and one per install step: " + std::to_string(accepted) + " of " + std::to_string(1 + steps));
	check(took >= flight, name + ": the install takes at least snapshot_timeout past the final Credit: " + std::to_string(took) + " ms");
	check(c.timed_out() == 0, name + ": no flight ends TimedOut");
	check(c.to_three[TransferKind::Begin] == 1, name + ": one Begin");
	check(released && c.flights.size() == 1 && c.flights[0].released == SnapshotReleaseReason::Installed, name + ": one flight, released Installed");
	check(three.activated_boundary.index == boundary && three.activated_boundary.term == c.terms.at(boundary), name + ": node 3 activates the leader's boundary and its term");
	check(three.validated_bytes == image, name + ": node 3 holds the leader's image, byte for byte");
	installed_state(c, boundary, name);
}

// Past the final Credit, one wait alone outlasts snapshot_timeout, once: node 3's ValidateImage
// (before the cutover) or its ActivateImage (after it) answered 1.5x the timeout late. No step
// moves the install meanwhile, so the flight ends TimedOut snapshot_timeout after node 3's last
// Accepted; the install then completes, by the next flight or past the cutover by the first.
void overhold(const std::string& name, bool activation) {
	Cluster c;
	const Index boundary = lag(c);
	auto* l = c.leader();
	if (!l) { check(false, name + ": a leader"); return; }
	const auto image = encode_image(std::vector<std::string>(l->applied.begin(), l->applied.begin() + static_cast<std::ptrdiff_t>(boundary)));
	auto& three = c.nodes.at(3);
	(activation ? three.activation_hold : three.hold) = 3 * flight / 2;
	c.isolated.clear();
	// A step moves the install a few dozen times; Accepted past `repeats` is a repeat without one.
	// Either bound ends the case on a FAIL line naming the expected end of the first flight.
	constexpr int repeats = 500;
	const auto expected = name + ": the first flight ends TimedOut snapshot_timeout after node 3's last Accepted";
	c.repeat_cap = repeats; c.repeating = expected;
	const auto deadline = [&] { return c.final_to_three && c.now >= std::max(c.last_accepted, c.last_credit) + 3 * flight; };
	const bool ended = c.until([&] { return (!c.flights.empty() && c.flights[0].released) || deadline(); }, 12 * flight);
	c.repeat_cap = 0;
	three.hold = three.activation_hold = 0;
	if (!ended || c.flights.empty() || !c.flights[0].released) {
		check(false, expected + ", not 3x snapshot_timeout after it: Accepted " + std::to_string(c.from_three[TransferKind::Accepted]));
		return;
	}
	const auto& one = c.flights[0];
	const auto quiet = one.ended - std::max(c.last_accepted, c.last_credit);
	const int accepted = c.from_three[TransferKind::Accepted];
	std::cerr << name << ": the first flight released " << int(*one.released) << ", " << quiet << " ms after node 3's last Accepted or Credit, Accepted " << accepted << "\n";
	check(c.final_to_three && c.from_three[TransferKind::Credit] >= 25, name + ": the wait falls past the final Credit");
	check(one.released == SnapshotReleaseReason::TimedOut, name + ": the first flight ends TimedOut");
	check(quiet >= flight && quiet <= flight + dt, name + ": snapshot_timeout after node 3's last Accepted, within a tick: " + std::to_string(quiet) + " ms");
	check(three.activations == (activation ? 1 : 0), name + ": the wait is the " + (activation ? "activation's" : "validation's"));
	const bool done = c.until([&] { return three.answered > 0; }, 8 * flight);
	c.until([&] { return std::all_of(c.flights.begin(), c.flights.end(), [](const Flight& f) { return f.released.has_value(); }); }, 2 * flight);
	std::cerr << name << ": " << c.flights.size() << " flight(s), released:";
	for (auto& f : c.flights) { std::cerr << ' ' << (f.released ? int(*f.released) : -1); }
	std::cerr << ", validations " << three.validations << ", activations " << three.activations << "\n";
	check(done, name + ": node 3 installs");
	check(std::all_of(c.flights.begin(), c.flights.end(), [](const Flight& f) { return f.released.has_value(); }), name + ": every flight is released");
	check(three.activations == 1, name + ": one activation: " + std::to_string(three.activations));
	// Before the cutover the leader's Cancel disposes the install and a second flight installs;
	// past it the Cancel is too late and the first flight's install completes.
	if (activation) { check(c.flights.size() == 1 && three.validations == 1, name + ": the install past the cutover completes, no second flight"); }
	else { check(c.flights.size() == 2 && c.flights[1].released == SnapshotReleaseReason::Installed && three.validations == 2, name + ": a second flight, released Installed"); }
	check(three.activated_boundary.index == boundary && three.activated_boundary.term == c.terms.at(boundary), name + ": node 3 activates the leader's boundary and its term");
	check(three.validated_bytes == image, name + ": node 3 holds the leader's image, byte for byte");
	check(three.validated_image.size() == boundary && three.validated_image.back() == "during11", name + ": the installed image holds the checkpoint's entries through during11");
	const auto placed = c.commit("after");
	l = c.leader();
	check(l && three.applied == l->applied, name + ": node 3's state equals the leader's");
	check(three.applied.size() == placed.index && !three.applied.empty() && three.applied.back() == "after", name + ": node 3 applies past the boundary");
	check(three.sink.fenced.empty(), name + ": node 3 never fences");
}

void stalled() { stall("stalled", true); }
void silent() { stall("silent", false); }

const std::map<std::string, void (*)()> cases{{"steady", &steady}, {"stalled", &stalled}, {"silent", &silent}, {"answering", &answering},
	{"step-readback", [] { step("step-readback", true); }}, {"step-storage", [] { step("step-storage", false); }},
	{"over-validate", [] { overhold("over-validate", false); }}, {"over-activate", [] { overhold("over-activate", true); }}};

}  // namespace

int main(int argc, char** argv) {
	if (argc > 1) {
		auto found = cases.find(argv[1]);
		if (found == cases.end()) { std::cerr << "unknown case " << argv[1] << '\n'; return 2; }
		found->second();
	} else {
		for (const auto& [name, run] : cases) { std::cerr << "case " << name << '\n'; run(); }
	}
	std::cout << checks << " snapshot-progress checks, " << failures << " failures\n";
	return failures ? 1 : 0;
}

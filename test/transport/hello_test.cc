// The node hello's limits and wire versions (docs/mechanisms/hello.md):
//   codec     the ten Limits and the wire range round-trip; a hello whose limits fail
//             validate_limits is refused; a peer outside the wire range is refused by name
//   leader    host 3's hello carries a 64 KiB command limit; host 1's transport reports it for
//             incarnation 3 before that source's first frame, and a leader fed the report holds
//             back a 512 KiB entry from 3 while 1 and 2 commit it (control: hello-limits-ignored)
//   version   a host speaking only wire version 2 never connects to one speaking 1: the acceptor
//             counts the refusal, and no frame crosses; a 1.0 host (the default, 1-1) links to a
//             peer speaking 1-2 at version 1, Link::wire on both ends; a host whose frame cannot
//             carry its own rpc_bytes is refused at construction
//             a dialer's DTHL0004 hello of 100 bytes, held open, is refused at once by the acceptor,
//             which counts one version_refused long before its handshake deadline
//   consensus_transport_hello_test <fixture dir> case
// Its hosts offer wire versions this build lacks, as a newer peer would (links.h refuses that otherwise).
#define CONSENSUS_SPOOF_VERSIONS
#include "rpc_hosts.h"
#include "consensus/core.h"
#include <deque>

namespace {
template <class E, class F> bool refuses(F f, std::string_view expect) {
	try {
		f();
	} catch (const E &error) {
		if (std::string_view(error.what()).find(expect) != std::string_view::npos)
			return true;
		std::printf("expected '%.*s', got '%s'\n", int(expect.size()), expect.data(), error.what());
		return false;
	}
	std::printf("not refused: %.*s\n", int(expect.size()), expect.data());
	return false;
}
Identity id(char c) {
	Identity r{};
	r.fill(c);
	return r;
}
Limits low() {
	Limits l;
	l.command_bytes = 64 << 10;
	l.rpc_bytes = 256 << 10;
	return l;
}

bool codec() {
	NodeHello hello{2, LinkLane::Control, false, id('K'), id('c'), 1, 1, 1, 3, low()};
	const auto bytes = encode_node_hello(hello);
	bool ok = bytes.size() == node_hello_size && decode_node_hello(bytes) == hello;
	// rpc_entries (the seventh limit, at 100 + 6 * 8) set to 0: validate_limits refuses it.
	auto zero = bytes;
	zero.replace(100 + 6 * 8, 8, std::string(8, '\0'));
	ok &= refuses<kronuz::journal::Corruption>([&] { (void)decode_node_hello(zero); }, "invalid limits");
	auto inverted = bytes;  // command_bytes above rpc_bytes
	inverted.replace(100 + 8, 8, inverted.substr(100 + 5 * 8, 8));
	inverted[100 + 8] = char(inverted[100 + 8] + 1);
	ok &= refuses<kronuz::journal::Corruption>([&] { (void)decode_node_hello(inverted); }, "invalid limits");
	auto wire = bytes;  // wire_min 0
	wire.replace(92, 4, std::string(4, '\0'));
	ok &= refuses<kronuz::journal::Corruption>([&] { (void)decode_node_hello(wire); }, "invalid wire version range");
	auto bad = hello;
	bad.limits.members = 0;
	ok &= refuses<std::invalid_argument>([&] { (void)encode_node_hello(bad); }, "invalid limits");
	// Wire ranges: any overlap is accepted, none refused by name.
	NodeHello local{1, LinkLane::Control, false, id('K'), id('a'), 1, 1, 2, 4, Limits{}};
	auto remote = hello;
	check_node_hello(remote, local, 2, false);  // 1-3 against 2-4
	remote.wire_min = remote.wire_max = 5;
	ok &= refuses<WireVersionRefused>([&] { check_node_hello(remote, local, 2, false); }, "wire versions 5-5 share none with 2-4");
	remote.wire_min = remote.wire_max = 1;
	ok &= refuses<WireVersionRefused>([&] { check_node_hello(remote, local, 2, false); }, "share none");
	std::printf("codec: %zu-byte hello round-trips with its limits and wire range; zero and inverted limits, wire_min 0 and two disjoint ranges refused: %s\n",
				bytes.size(), ok ? "ok" : "FAILED");
	return ok;
}

// Three Cores in one process; messages cross one FIFO at once, disk and apply complete at once.
struct Cores {
	struct Node {
		std::unique_ptr<Core> core;
		std::vector<std::string> applied;
	};
	std::map<NodeId, Node> nodes;
	std::deque<std::tuple<NodeId, NodeId, Message>> wire;
	std::uint64_t now = 100, big_to_3 = 0;  // appends from 1 to 3 that carried an entry past 3's command limit
	bool cut = false;                        // messages between 1 and 3 are lost
	static FixedConfiguration config(NodeId local) {
		FixedConfiguration c;
		c.cluster[0] = 'P';
		c.configuration[0] = 'R';
		c.local = local;
		c.voters = {1, 2, 3};
		return c;
	}
	Cores() {
		for (NodeId n : {1u, 2u, 3u}) {
			RecoveredState s;
			s.configuration = config(n);
			nodes[n].core = std::make_unique<Core>(config(n), std::move(s), Limits{}, Timing{20, 40, 100, 200, 60000});
			consume(n, nodes[n].core->step(Tick{now, 100 + 20 * n}));
			consume(n, nodes[n].core->step(Start{}));
		}
	}
	void consume(NodeId n, Actions actions) {
		auto &node = nodes.at(n);
		for (auto &a : actions) {
			if (auto p = std::get_if<Persist>(&a)) {
				consume(n, node.core->step(Persisted{p->token}));
			} else if (auto s = std::get_if<Send>(&a)) {
				if (cut && ((n == 1 && s->peer == 3) || (n == 3 && s->peer == 1)))
					continue;
				if (auto *append = std::get_if<AppendRequest>(&s->message); append && n == 1 && s->peer == 3)
					for (auto &e : append->entries)
						big_to_3 += e.payload.size() > low().command_bytes;
				wire.emplace_back(n, s->peer, s->message);
			} else if (auto c = std::get_if<Committed>(&a)) {
				for (const auto &e : c->entries)
					if (e.kind == EntryKind::Command)
						node.applied.push_back(e.payload);
				consume(n, node.core->step(Applied{c->entries.back().index}));
			} else if (auto pc = std::get_if<PersistCheckpoint>(&a)) {
				consume(n, node.core->step(Persisted{pc->token}));
			}
		}
	}
	void run(std::uint64_t ms) {
		for (std::uint64_t t = 0; t < ms; t += 10) {
			now += 10;
			for (auto &[n, node] : nodes)
				consume(n, node.core->step(Tick{now, 100 + 20 * n}));
			for (std::size_t bound = 100000; !wire.empty() && bound--;) {
				auto [from, to, message] = std::move(wire.front());
				wire.pop_front();
				consume(to, nodes.at(to).core->step(Tick{now, 100 + 20 * to}));
				consume(to, nodes.at(to).core->step(Receive{from, std::move(message)}));
			}
		}
	}
	bool has(NodeId n, std::size_t bytes) const {
		const auto &a = nodes.at(n).applied;
		return std::any_of(a.begin(), a.end(), [&](const std::string &p) { return p.size() == bytes; });
	}
};

bool leader() {
	Host one(1, 2), three(3, 2);
	HostTransportOptions small;
	small.links.limits = low();
	one.open(addresses({&three}));
	three.open(addresses({&one}), small);
	const GroupId g = 1000;
	one.stores({g});
	three.stores({g});
	std::mutex mutex;
	std::vector<PeerLimits> reports;
	std::atomic<int> delivered{0};
	const auto k = one.transport->loop_of_group(g);
	one.transport->on_peer_limits(k, [&](GroupId group, const PeerLimits &report) {
		std::lock_guard hold(mutex);
		if (group == g)
			reports.push_back(report);
	});
	one.transport->on_deliver(k, [&](const Received &) {
		std::lock_guard hold(mutex);
		delivered += !reports.empty();  // the report came first
		return true;
	});
	one.start();
	three.start();
	const auto at = three.transport->loop_of_group(g);
	const bool arrived = until([&] {
		three.post(at, [&] { three.transport->send(at, LinkLane::Control, FrameKind::control, {g, 3, 1}, 1, "vote"); });
		return delivered > 0;
	}, 10s);
	std::this_thread::sleep_for(100ms);
	one.stop();
	three.stop();
	std::vector<PeerLimits> got;
	{
		std::lock_guard hold(mutex);
		got = reports;
	}
	const bool reported = arrived && got.size() == 1 && got[0].incarnation == 3 && got[0].limits == low();

	// A 512 KiB command reaches the leader's log while 3 is cut off (M8: a leader admits only what
	// every reported member takes), then the report arrives: 1 and 2 commit it, no append to 3 carries it.
	Cores cores;
	cores.consume(1, cores.nodes.at(1).core->step(Tick{cores.now, 100}));
	cores.run(400);
	auto &lead = *cores.nodes.at(1).core;
	bool ok = reported && lead.role() == Role::Leader;
	cores.cut = true;
	cores.consume(1, lead.step(Propose{1, std::string(512 << 10, 'x')}));
	cores.run(100);
	for (auto &report : got)
		cores.consume(1, lead.step(report));
	cores.cut = false;
	cores.run(3000);
	ok &= cores.has(1, 512 << 10) && cores.has(2, 512 << 10) && !cores.has(3, 512 << 10) && !cores.big_to_3;
	std::printf("leader: host 1 reported %zu limits for incarnation %llu (command_bytes %zu); leader %s; the 512 KiB entry applied on 1: %s, 2: %s, 3: %s; appends to 3 carrying it: %llu %s\n",
				got.size(), (unsigned long long)(got.empty() ? 0 : got[0].incarnation), got.empty() ? 0 : got[0].limits.command_bytes,
				lead.role() == Role::Leader ? "1" : "none", cores.has(1, 512 << 10) ? "yes" : "no", cores.has(2, 512 << 10) ? "yes" : "no",
				cores.has(3, 512 << 10) ? "yes" : "no", (unsigned long long)cores.big_to_3, ok ? "ok" : "FAILED");
	return ok;
}

bool version() {
	Host one(1, 1), two(2, 1);
	HostTransportOptions newer;
	newer.links.wire_min = newer.links.wire_max = 2;
	one.open(addresses({&two}));
	two.open(addresses({&one}), newer);
	const GroupId g = 1000;
	one.stores({g});
	two.stores({g});
	std::atomic<int> delivered{0};
	one.transport->on_deliver(0, [&](const Received &) {
		++delivered;
		return true;
	});
	one.start();
	two.start();
	const bool refused = until([&] {
		two.post(0, [&] { two.transport->send(0, LinkLane::Control, FrameKind::control, {g, 2, 1}, 1, "vote"); });
		return one.loops[0]->at([&] { return one.transport->link_stats(0).version_refused; }) >= 2 &&
			   two.loops[0]->at([&] { return two.transport->link_stats(0).version_refused; }) >= 1;
	}, 10s);
	const auto older_refused = one.loops[0]->at([&] { return one.transport->link_stats(0).version_refused; });
	const auto newer_refused = two.loops[0]->at([&] { return two.transport->link_stats(0).version_refused; });
	const auto links = one.loops[0]->at([&] { return one.transport->link_stats(0).established; }) +
					   two.loops[0]->at([&] { return two.transport->link_stats(0).established; });
	one.stop();
	two.stop();
	// A 1.0 node, LinkOptions' defaults, links to a peer of wire range 1-2 at version 1.
	const LinkOptions defaults;
	const bool floor = defaults.wire_min == wire_floor && defaults.wire_max == wire_version && defaults.rpc_min == rpc_floor;
	Host older(1, 1), ranged(2, 1);
	HostTransportOptions wider;
	wider.links.wire_max = 2;
	older.open(addresses({&ranged}));
	ranged.open(addresses({&older}), wider);
	older.stores({g});
	ranged.stores({g});
	std::atomic<int> arrived{0};
	older.transport->on_deliver(0, [&](const Received &) {
		++arrived;
		return true;
	});
	older.start();
	ranged.start();
	const bool linked = until([&] {
		ranged.post(0, [&] { ranged.transport->send(0, LinkLane::Control, FrameKind::control, {g, 2, 1}, 1, "vote"); });
		return arrived.load() > 0;
	}, 10s);
	const auto older_wire = older.loops[0]->at([&] { return older.transport->wire(0, 2, LinkLane::Control); });
	const auto ranged_wire = ranged.loops[0]->at([&] { return ranged.transport->wire(0, 1, LinkLane::Control); });
	const auto wire_refused = older.loops[0]->at([&] { return older.transport->link_stats(0).version_refused; }) +
							  ranged.loops[0]->at([&] { return ranged.transport->link_stats(0).version_refused; });
	older.stop();
	ranged.stop();
	const bool at_one = floor && linked && older_wire == 1 && ranged_wire == 1 && !wire_refused;
	HostTransportOptions tight;
	tight.links.connection.maximum_frame = 1 << 20;  // below a 2 MiB rpc_bytes frame
	Host three(3, 1);
	const bool small = refuses<std::invalid_argument>([&] { three.open({{1, {"127.0.0.1", 1}}}, tight); }, "maximum_frame below a frame");
	// rpc_bytes 16 KiB fits a 32 KiB frame; the lane's 65,584-byte Call does not.
	HostTransportOptions chunk;
	chunk.links.limits.command_bytes = 4 << 10;
	chunk.links.limits.rpc_bytes = 16 << 10;
	chunk.links.limits.rpc_entries = 16;
	chunk.links.connection.maximum_frame = 32 << 10;
	Host four(4, 1);
	const bool below_chunk = refuses<std::invalid_argument>([&] { four.open({{1, {"127.0.0.1", 1}}}, chunk); }, "below the RPC lane's largest frame");
	// Any RFTXFR version reaches the Driver as a transfer, which refuses one it does not read by name.
	const bool transfers = is_transfer(Received{{}, 2, true, "RFTXFR02"}) && is_transfer(Received{{}, 2, true, "RFTXFR01"}) &&
						   !is_transfer(Received{{}, 2, true, "RFTXF"});
	const bool ok = refused && newer_refused >= 1 && !links && !delivered && at_one && small && below_chunk && transfers;
	std::printf("version: the wire 2-2 end named %llu refusals; hellos refused by wire version on host 1: %llu%s; links established %llu; frames delivered %d; 1-1 and 1-2 linked: %s at wire %u and %u, refusals %llu, defaults at the floor: %s; a 1 MiB frame for 2 MiB rpc_bytes refused: %s; a 32 KiB frame below the lane's %zu refused: %s; any RFTXFR version a transfer: %s %s\n",
				(unsigned long long)newer_refused, (unsigned long long)older_refused, refused ? " (reached)" : " (not reached)", (unsigned long long)links, delivered.load(), linked ? "yes" : "no", older_wire, ranged_wire,
				(unsigned long long)wire_refused, floor ? "yes" : "no", small ? "yes" : "no", rpc::frame_bytes,
				below_chunk ? "yes" : "no", transfers ? "yes" : "no", ok ? "ok" : "FAILED");
	return ok;
}

// A dialer's DTHL0004 hello, 100 bytes, held open: the acceptor judges its magic when the 8 bytes
// arrive and refuses it by name, not when its 180 bytes or its 30 s deadline do.
bool short_hello() {
	Host one(1, 1);
	HostTransportOptions slow;
	slow.links.connection.handshake = 30s;
	one.open({}, slow);
	one.start();
	asio::io_context io;
	task::asio_scheduler scheduler{io.get_executor()};
	tcp::socket socket(io);
	socket.connect({asio::ip::address_v4::loopback(), one.port()});
	auto tls = context("two");
	std::map<NodeId, Fingerprint> pins{{1, pin_of("one")}, {2, pin_of("two")}};
	NodePins mine(2, pins, tls->native_handle());
	Connection dialer(task::scheduler_ref::of(scheduler), std::move(socket), tls, true);
	bool done = false, sent = false;
	task::spawn(task::scheduler_ref::of(scheduler), dialer.handshake(mine, 1, task::cancel_token{}),
				[&](std::exception_ptr error, std::optional<NodeId> node) {
					const std::string hello = "DTHL0004" + std::string(92, 'x');
					sent = !error && node == 1u && SSL_write(dialer.native_handle(), hello.data(), int(hello.size())) == int(hello.size());
					done = true;
				});
	for (auto stop = steady::now() + 5s; !done && steady::now() < stop;) {
		io.restart();
		io.run_for(5ms);
	}
	const auto start = steady::now();
	std::uint64_t count = 0;
	until([&] { return (count = one.loops[0]->at([&] { return one.transport->link_stats(0).version_refused; })) >= 1; }, 5s);
	const auto took = ms_since(start);
	one.stop();
	const bool ok = sent && count == 1;
	std::printf("short: a 100-byte DTHL0004 hello, held open, was refused by name after %llu ms (handshake deadline 30000): %llu refusals counted %s\n",
				(unsigned long long)took, (unsigned long long)count, ok ? "ok" : "FAILED");
	return ok;
}

// A dialer whose wire range is disjoint from the listener's names the refusal: the listener
// answers once with its refusing hello and the dialer counts one version_refused, so each end
// counts exactly one and no link is made. Host 1 only listens; host 2 dials once.
bool disjoint() {
	Host one(1, 1), two(2, 1);
	HostTransportOptions newer;
	newer.links.wire_min = newer.links.wire_max = 2;
	one.open({});
	two.open(addresses({&one}), newer);
	const GroupId g = 1000;
	one.stores({g});
	two.stores({g});
	one.start();
	two.start();
	two.post(0, [&] { two.transport->send(0, LinkLane::Control, FrameKind::control, {g, 2, 1}, 1, "vote"); });
	const auto dialer = [&] { return two.loops[0]->at([&] { return two.transport->link_stats(0); }); };
	const auto listener = [&] { return one.loops[0]->at([&] { return one.transport->link_stats(0); }); };
	const bool reached = until([&] { return dialer().version_refused >= 1 && listener().version_refused >= 1; }, 10'000);
	const auto d = dialer();
	const auto l = listener();
	one.stop();
	two.stop();
	const bool ok = reached && d.version_refused == 1 && l.version_refused == 1 && !d.established && !l.established;
	std::printf("disjoint: a wire 2-2 dialer against a 1-1 listener counted %llu version_refused, the listener %llu; links established %llu and %llu %s\n",
				(unsigned long long)d.version_refused, (unsigned long long)l.version_refused, (unsigned long long)d.established,
				(unsigned long long)l.established, ok ? "ok" : "FAILED");
	return ok;
}
} // namespace

int main(int argc, char **argv) {
	if (argc != 3) {
		std::fprintf(stderr, "usage: %s <fixture dir> codec|leader|version|disjoint\n", argv[0]);
		return 2;
	}
	fixture = argv[1];
	const std::string which = argv[2];
	bool ok;
	if (which == "codec")
		ok = codec();
	else if (which == "leader")
		ok = leader();
	else if (which == "version")
		ok = version() && short_hello();

	else if (which == "disjoint")
		ok = disjoint();
	else
		return 2;
	std::fflush(stdout);
	return ok ? 0 : 1;
}

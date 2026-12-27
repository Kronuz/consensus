// Groups cases on credit: the reader's bound, refill, credit owed while a connection cannot send, owe order and the receive bound
#include "groups_test_support.h"

using namespace groups_test_detail;

// Group 1's loop on the receiver stalls 1.5 s while its sender queues 40 data frames of 64 KiB
// against a 256 KiB window: the receiver holds at most the window of them, group 2's
// heartbeats on another loop keep arriving, and every frame arrives once the loop resumes.
bool credit() {
	constexpr std::uint32_t L = 2;
	HostTransportOptions options;
	options.window = 256 * 1024;
	Host one(1, L), two(2, L);
	one.open(addresses({&two}), options);
	two.open(addresses({&one}), options);
	// Group 2 runs on the loop that reads node 1's connection on host 2; group 1 on the other.
	const auto reading = two.transport->loop_of_node(1), stalled = 1 - reading;
	const auto g1 = groups_on(L, stalled, 1)[0], g2 = groups_on(L, reading, 1)[0];
	one.stores({g1, g2});
	two.stores({g1, g2});
	std::atomic<std::uint64_t> g1_delivered{0}, held_at_resume{0}, disordered{0};
	Beats g2_beats;  // on loop `reading`
	two.transport->on_deliver(stalled, [&](const Received &r) {
		if (!g1_delivered)  // the first after the stall: what arrived at the reader meanwhile
			held_at_resume = two.transport->stats(reading).received - g2_beats.count;
		disordered += number(r.payload) != g1_delivered++;
		return true;
	});
	two.transport->on_deliver(reading, [&](const Received &) {
		g2_beats.beat();
		return true;
	});
	one.start();
	two.start();
	auto heartbeat = [&] {
		const auto k = one.transport->loop_of_group(g2);
		one.post(k, [&, k] { one.transport->send(k, LinkLane::Control, FrameKind::control, {g2, 1, 2}, 2, "heartbeat"); });
	};
	step("credit: the connection comes up");
	warm(heartbeat, [&] { return g2_beats.count > 0; });
	step("credit: group 1's loop stalls 1.5 s under 40 frames");
	const auto before = g2_beats.count.load();
	two.post(stalled, [] { std::this_thread::sleep_for(1500ms); });
	const auto start = steady::now();
	one.post(one.transport->loop_of_group(g1), [&] {
		for (std::uint64_t i = 0; i != 40; ++i)
			one.transport->send(one.transport->loop_of_group(g1), LinkLane::Control, FrameKind::data, {g1, 1, 2}, 2,
								number(i) + std::string(64 * 1024 - 8, 'x'));
	});
	while ((ms_since(start) < 2500 || g1_delivered < 40) && ms_since(start) < 15'000) {
		heartbeat();
		std::this_thread::sleep_for(50ms);
	}
	one.stop();
	two.stop();
	held_at_resume -= std::min(held_at_resume.load(), before);
	const auto g2_gap = g2_beats.worst;
	const auto g2_delivered = g2_beats.count - before;
	const auto window_frames = options.window / (64 * 1024 + frame_header) + 1;
	std::printf("credit: group 1's loop stalled 1.5 s; the reader held %llu of its 40 frames (window %llu frames), all %llu arrived in order (%llu out); group 2 got %llu heartbeats, longest gap %llu ms\n",
				(unsigned long long)held_at_resume.load(), (unsigned long long)window_frames, (unsigned long long)g1_delivered.load(),
				(unsigned long long)disordered.load(), (unsigned long long)g2_delivered, (unsigned long long)g2_gap);
	assert(g1_delivered == 40 && !disordered);
	return held_at_resume <= window_frames + 2 && g2_gap < 500;
}

// reader_test (async-drivers D10): group 1's admission is full for 3 s, so its frames are refused,
// while its leader sends an append every 10 ms; group 2, on the same loop, gets a heartbeat every
// 100 ms. Its longest gap stays under its 1,000 ms election timeout plus what the host kept this
// process from running (Lag).
bool reader() {
	constexpr std::uint32_t L = 2;
	Host one(1, L), two(2, L);
	one.open(addresses({&two}));
	two.open(addresses({&one}));
	// Both groups run on the loop where host 2 reads node 1's connection.
	const auto reading = two.transport->loop_of_node(1);
	const auto ids = groups_on(L, reading, 2);
	const GroupId g1 = ids[0], g2 = ids[1];
	one.stores(ids);
	two.stores(ids);
	std::uint64_t delivered_1 = 0, refused_1 = 0;  // on loop `reading`
	Beats beats_2;
	std::atomic<bool> busy{false};
	steady::time_point start;
	two.transport->on_deliver(reading, [&](const Received &r) {
		if (r.route.group == g1) {
			if (busy && ms_since(start) < 3000) {
				++refused_1;
				return false;
			}
			++delivered_1;
			return true;
		}
		beats_2.beat();
		return true;
	});
	one.start();
	two.start();
	AppendRequest append{1, 1, 0, 0, 0, 0, {{1, 1, EntryKind::Command, std::string(1024, 'a')}}};
	AppendRequest heartbeat{1, 1, 0, 0, 0, 0, {}};
	const auto hb = one.transport->loop_of_group(g2);
	step("reader: the connection comes up");
	warm([&] { one.post(hb, [&] { send_message(*one.transport, hb, g2, 1, 2, Send{2, heartbeat}); }); },
		 [&] { return beats_2.count > 0; });
	step("reader: 5 s of appends and heartbeats");
	Lag lag;
	start = steady::now();
	busy = true;
	// A signed tick: libc++'s steady sleep_until subtracts in the time point's own rep, so with an
	// unsigned one a slot already past (a loaded host) sleeps for centuries.
	for (std::int64_t tick = 0; ms_since(start) < 5000; ++tick) {
		const auto at = one.transport->loop_of_group(g1);
		one.post(at, [&, at] { send_message(*one.transport, at, g1, 1, 2, Send{2, append}); });
		if (tick % 10 == 0)
			one.post(hb, [&] { send_message(*one.transport, hb, g2, 1, 2, Send{2, heartbeat}); });
		std::this_thread::sleep_until(start + (tick + 1) * 10ms);
	}
	std::this_thread::sleep_for(200ms);
	const auto lagged = lag.stop();
	step("reader: the hosts stop");
	one.stop();
	two.stop();
	const auto bound = 1000 + lagged;
	const bool ok = beats_2.worst < bound && refused_1 && delivered_1;
	std::printf("reader_test: group2_heartbeats=%llu group2_longest_gap_ms=%llu of %llu allowed (1,000 plus the host's %llu ms of lag) "
				"group1_delivered=%llu group1_refused=%llu %s\n",
				(unsigned long long)beats_2.count.load(), (unsigned long long)beats_2.worst, (unsigned long long)bound,
				(unsigned long long)lagged, (unsigned long long)delivered_1, (unsigned long long)refused_1,
				ok ? "ok" : "FAILS: group 2 would start an election");
	return ok;
}

// Credit comes back. Frames of 40 KiB against a 64 KiB window go one at a time, so any credit
// lost wedges the group: the receiver refuses frames for 1 s, then a marker frame still arrives
// (refused frames return their credit); then it restarts while a frame it never delivered is
// outstanding, and a marker arrives over the next connection (which starts with none).
void refill() {
	constexpr std::uint32_t L = 2;
	HostTransportOptions options;
	options.window = 64 * 1024;
	asio::io_context io;
	const auto port = free_port(io, asio::ip::address_v4::loopback());  // kept over two's restart
	auto one = std::make_unique<Host>(1, L);
	auto two = std::make_unique<Host>(2, L, port);
	one->open(addresses({two.get()}), options);
	two->open(addresses({one.get()}), options);
	const GroupId g = groups_on(L, 1, 1)[0];
	one->stores({g});
	two->stores({g});
	std::atomic<std::uint64_t> taken{0}, refused{0}, marked{0};
	std::atomic<bool> refuse{false}, slow{false};
	auto receive = [&](Host &h) {
		for (std::uint32_t k = 0; k != L; ++k)
			h.transport->on_deliver(k, [&](const Received &r) {
				if (refuse) {
					++refused;
					return false;
				}
				if (slow)
					std::this_thread::sleep_for(300ms);
				++taken;
				marked += r.payload == "M";
				return true;
			});
	};
	receive(*two);
	one->start();
	two->start();
	const auto k = one->transport->loop_of_group(g);
	auto send = [&](int n) {
		one->post(k, [&, n, k] {
			for (int i = 0; i != n; ++i)
				one->transport->send(k, LinkLane::Control, FrameKind::data, {g, 1, 2}, 2, std::string(40 * 1024, 'x'));
		});
	};
	// A marker data frame every 50 ms until one arrives, for at most 10 s.
	auto marker_arrives = [&] {
		marked = 0;
		for (int i = 0; i != 200 && !marked; ++i) {
			one->post(k, [&, k] { one->transport->send(k, LinkLane::Control, FrameKind::data, {g, 1, 2}, 2, "M"); });
			std::this_thread::sleep_for(50ms);
		}
		return marked > 0;
	};
	step("refill: the connection comes up");
	warm([&] { send(1); }, [&] { return taken > 0; });
	step("refill: frames refused for 1 s");
	refuse = true;
	for (int i = 0; i != 50; ++i) {
		send(2);
		std::this_thread::sleep_for(20ms);
	}
	std::this_thread::sleep_for(300ms);
	refuse = false;
	step("refill: a marker after the refusals");
	const bool after_refusals = marker_arrives();
	step("refill: the receiver restarts with a frame outstanding");
	slow = true;
	send(3);
	std::this_thread::sleep_for(150ms);  // the first is in the receiver's 300 ms delivery
	two.reset();
	slow = false;
	two = std::make_unique<Host>(2, L, port);
	two->open(addresses({one.get()}), options);
	two->stores({g});
	receive(*two);
	two->start();
	step("refill: a marker over the next connection");
	const bool after_restart = marker_arrives();
	one->stop();
	two->stop();
	std::printf("refill: %llu frames refused, then a marker arrived: %s; after the receiver's restart with a frame outstanding, a marker arrived: %s\n",
				(unsigned long long)refused.load(), after_refusals ? "yes" : "NO (credit leaked)",
				after_restart ? "yes" : "NO (credit leaked)");
	assert(refused >= 8 && after_refusals && after_restart);  // 8 frames: 5 windows
}

// backlog: credit owed while the connection cannot send. Node 1, over raw Links through a Gate,
// opens 6,000 groups on host 2. The gate then holds host 2's sends while host 2 sends node 1
// 24 MiB, far over what the sockets buffer, so host 2's queue empties at most once more; node 1
// sends 3 data frames to each group, round by round, and host 2 owes the 18,000 records, past
// 4,096, so `owe` merges them per group. Once all have arrived the gate opens: each group's
// credit comes back whole, as values, in fewer credit frames than data frames (a merge ran).
void backlog() {
	constexpr std::size_t N = 6000, R = 3, B = 6;
	HostTransportOptions options;
	options.links.connection.dead_after = 60s;  // while the gate holds, host 2's writes wait and node 1 hears nothing
	Host two(2, 1);
	two.open({}, options);
	std::vector<GroupId> groups, bulk;
	for (std::size_t i = 0; i != N; ++i)
		groups.push_back(10'001 + i);
	for (std::size_t i = 0; i != B; ++i)
		bulk.push_back(90'001 + i);
	two.stores(groups);
	two.stores(bulk);
	std::atomic<std::uint64_t> delivered{0};
	two.transport->on_deliver(0, [&](const Received &r) {
		delivered += r.route.source == 1;
		return true;
	});
	two.start();
	const auto &stats = two.transport->stats(0);
	Gate gate(two.port());
	RawPeer one(1, 2, gate.port(), options.links);

	step("backlog: node 1 opens 6,000 groups on host 2");
	const bool up = one.dial(2);
	assert(up);
	std::vector<std::string> opens;
	for (auto g : groups)
		opens.push_back(encode_open(g, Host::test_open()));
	one.send(opens);
	const bool opened = until([&] { return stats.opens >= N; }, 10'000);

	step("backlog: the gate holds host 2's sends; host 2 sends node 1 24 MiB");
	gate.hold(true);
	const auto sent_before = stats.sent.load();
	two.post(0, [&] {
		for (auto g : bulk)
			two.transport->send(0, LinkLane::Control, FrameKind::data, {g, 2, 1}, 1, std::string((4 << 20) - 1024, 'B'));
	});
	const bool backed = until([&] { return stats.sent > sent_before; }, 10'000);

	step("backlog: node 1 sends 3 data frames to each group while host 2 cannot send");
	std::vector<std::string> frames;
	std::map<GroupId, std::uint64_t> expected;
	std::uint64_t total = 0;
	for (std::size_t r = 0; r != R; ++r)
		for (std::size_t i = 0; i != N; ++i) {
			const std::string payload(1 + (i + 7 * r) % 13, char('a' + r));
			frames.push_back(RawPeer::frame(groups[i], 1, 2, payload, FrameKind::data));
			expected[groups[i]] += frame_header + payload.size();
			total += frame_header + payload.size();
		}
	one.send(frames);
	const bool arrived = until([&] { return delivered == N * R; }, 10'000);
	const auto read_by_then = one.big.load(), sent_by_then = stats.sent - sent_before;

	step("backlog: the gate opens; the credit comes back");
	gate.hold(false);
	const bool credited = until([&] { return one.credited >= total; }, 10'000);
	std::this_thread::sleep_for(200ms);  // credit over the total would arrive too
	const auto got = one.loop.at([&] { return one.credit; });
	std::size_t short_of = 0, over = 0;
	for (auto &[g, want] : expected) {
		const auto it = got.find(g);
		const auto have = it == got.end() ? 0 : it->second;
		if (have != want && short_of + over < 5)
			std::printf("backlog: group %llu credited %llu of %llu\n", (unsigned long long)g, (unsigned long long)have,
						(unsigned long long)want);
		short_of += have < want;
		over += have > want;
	}
	std::printf("backlog: up %s, %llu opens; by the time host 2 delivered %llu of %zu data frames, it had handed its connection "
				"%llu frames and node 1 read %llu of %llu bulk frames\n",
				up ? "yes" : "NO", (unsigned long long)stats.opens.load(), (unsigned long long)delivered.load(), N * R,
				(unsigned long long)sent_by_then, (unsigned long long)read_by_then, (unsigned long long)B);
	std::printf("backlog: credit %llu of %llu bytes in %llu credit frames for %zu frames (fewer: merged); groups credited %zu of %zu, "
				"short %zu, over %zu, other groups %zu; closed %llu\n",
				(unsigned long long)one.credited.load(), (unsigned long long)total, (unsigned long long)one.credits.load(), N * R,
				got.size(), N, short_of, over, got.size() > N ? got.size() - N : 0, (unsigned long long)one.closed.load());
	assert(opened && backed && arrived && credited);
	assert(read_by_then == 0 && "the gate held host 2's sends");
	assert(short_of == 0 && over == 0 && got.size() == N && "every group's credit, whole");
	assert(one.credits < N * R && one.closed == 0 && "the owed records merged");
}

// owe-order: control frames leave before what a connection owes (feed-scan review N2). As in
// backlog, the gate holds host 2's sends behind 24 MiB while node 1's data frames make host 2 owe
// 2,000 groups' credit; then host 2 queues 10 control frames for node 1. Once the gate opens,
// node 1 reads every control frame before any credit.
void owe_order() {
	constexpr std::size_t N = 2000, B = 6;
	HostTransportOptions options;
	options.links.connection.dead_after = 60s;
	Host two(2, 1);
	two.open({}, options);
	std::vector<GroupId> groups, bulk;
	for (std::size_t i = 0; i != N; ++i)
		groups.push_back(10'001 + i);
	for (std::size_t i = 0; i != B; ++i)
		bulk.push_back(90'001 + i);
	const GroupId beat = 80'001;
	two.stores(groups);
	two.stores(bulk);
	two.stores({beat});
	std::atomic<std::uint64_t> delivered{0};
	two.transport->on_deliver(0, [&](const Received &r) {
		delivered += r.route.source == 1;
		return true;
	});
	two.start();
	const auto &stats = two.transport->stats(0);
	Gate gate(two.port());
	RawPeer one(1, 2, gate.port(), options.links);
	step("owe-order: node 1 opens 2,000 groups on host 2");
	const bool up = one.dial(2);
	assert(up);
	std::vector<std::string> opens;
	for (auto g : groups)
		opens.push_back(encode_open(g, Host::test_open()));
	one.send(opens);
	const bool opened = until([&] { return stats.opens >= N; }, 10'000);
	step("owe-order: the gate holds host 2's sends behind 24 MiB; node 1 sends a data frame to each group");
	gate.hold(true);
	const auto sent_before = stats.sent.load();
	two.post(0, [&] {
		for (auto g : bulk)
			two.transport->send(0, LinkLane::Control, FrameKind::data, {g, 2, 1}, 1, std::string((4 << 20) - 1024, 'B'));
	});
	// Backed: host 2's connection has stopped taking frames (the kernel buffers absorb the first
	// bulk frames, so credit repaid before it stalls would go out ahead of the control frames).
	auto last = stats.sent.load();
	auto steady_since = steady::now();
	const bool backed = until(
		[&] {
			if (const auto now = stats.sent.load(); now != last)
				last = now, steady_since = steady::now();
			return last > sent_before && ms_since(steady_since) >= 500;
		},
		30'000);
	std::printf("owe-order: host 2's connection took %llu frames before it stalled\n", (unsigned long long)(last - sent_before));
	std::vector<std::string> frames;
	for (auto g : groups)
		frames.push_back(RawPeer::frame(g, 1, 2, "d", FrameKind::data));
	one.send(frames);
	const bool arrived = until([&] { return delivered == N && stats.owed >= N; }, 10'000);
	step("owe-order: host 2 queues 10 control frames for node 1; the gate opens");
	two.post(0, [&] {
		for (int i = 0; i != 10; ++i)
			two.transport->send(0, LinkLane::Control, FrameKind::control, {beat, 2, 1}, 1, "beat");
	});
	std::this_thread::sleep_for(100ms);
	gate.hold(false);
	const bool read = until([&] { return one.controls >= 10 && one.credited >= N * (frame_header + 1); }, 20'000);
	std::printf("owe-order: up %s, opened %s, backed %s, host 2 owed %llu records; node 1 read %llu control frames and %llu credit frames, "
				"%llu of them before the first control frame\n",
				up ? "yes" : "NO", opened ? "yes" : "NO", backed ? "yes" : "NO", (unsigned long long)N, (unsigned long long)one.controls.load(),
				(unsigned long long)one.credits.load(), (unsigned long long)one.credits_at_control.load());
	assert(opened && backed && arrived && read);
	assert(one.credits_at_control == 0 && "control frames go before credit");
}

// receive-bound: what a connection's frames for one group may hold on the receiver before its
// group loop takes them (transport-groups review N2). Host 2 has 2 loops; g sits on the loop
// that does not read node 1's connection, and that loop is held. Node 1 sends g 8 data frames
// of 16,000 B against a 64 KiB window: the receiver ends the connection at the fifth (`overrun`)
// and delivers at most 4 once the loop goes on. On a new connection node 1 sends g 1,000 control
// frames: at most 256 are held and delivered, the rest refused (`flooded`), and the connection
// stays up and delivers g's next frame.
void receive_bound() {
	constexpr std::uint32_t L = 2;
	HostTransportOptions options;
	options.window = 64 << 10;
	Host two(2, L);
	two.open({}, options);
	const auto reader = two.transport->loop_of_node(1), held = 1 - reader;
	const GroupId g = groups_on(L, held, 1)[0];
	two.stores({g});
	std::atomic<std::uint64_t> data{0}, control{0};
	for (std::uint32_t k = 0; k != L; ++k)
		two.transport->on_deliver(k, [&](const Received &r) {
			(r.data ? data : control) += r.route.group == g;
			return true;
		});
	two.start();
	std::atomic<bool> hold{false};
	auto stall = [&] {
		hold = true;
		two.post(held, [&] {
			while (hold)
				std::this_thread::sleep_for(1ms);
		});
	};
	const auto open = encode_open(g, Host::test_open());
	RawPeer one(1, 2, two.port());

	step("receive-bound: node 1 sends 8 frames of 16,000 B past g's 64 KiB window while g's loop is held");
	const bool up = one.dial(2);
	assert(up);
	one.send(open);
	const bool opened = until([&] { return total(two, &HostTransportStats::opens) >= 1; }, 10'000);
	stall();
	std::vector<std::string> frames;
	for (int i = 0; i != 8; ++i)
		frames.push_back(RawPeer::frame(g, 1, 2, std::string(16'000, 'd'), FrameKind::data));
	one.send(frames);
	const bool ended = until([&] { return one.ended >= 1; }, 10'000);
	hold = false;
	std::this_thread::sleep_for(300ms);
	std::printf("receive-bound: opened %s; the connection ended: %s (overrun %llu); delivered %llu of 8 data frames\n", opened ? "yes" : "NO",
				ended ? "yes" : "NO", (unsigned long long)total(two, &HostTransportStats::overrun), (unsigned long long)data.load());
	assert(opened && ended && total(two, &HostTransportStats::overrun) == 1 && data <= 4);

	step("receive-bound: on a new connection node 1 sends g 1,000 control frames while g's loop is held");
	const bool again = one.dial(2);
	assert(again);
	one.send(open);
	const bool reopened = until([&] { return total(two, &HostTransportStats::opens) >= 2; }, 10'000);
	stall();
	frames.clear();
	for (int i = 0; i != 1000; ++i)
		frames.push_back(RawPeer::frame(g, 1, 2, "c"));
	one.send(frames);
	const bool refused = until([&] { return total(two, &HostTransportStats::flooded) >= 1000 - options.arriving; }, 10'000);
	hold = false;
	const bool taken = until([&] { return control >= options.arriving; }, 10'000);
	std::this_thread::sleep_for(100ms);
	const auto delivered = control.load();
	one.send(RawPeer::frame(g, 1, 2, "next"));
	const bool next = until([&] { return control == options.arriving + 1; }, 10'000);
	std::printf("receive-bound: reopened %s; flooded %llu, delivered %llu of 1,000, then the next frame: %s; the connection ended %d time(s)\n",
				reopened ? "yes" : "NO", (unsigned long long)total(two, &HostTransportStats::flooded), (unsigned long long)delivered,
				next ? "yes" : "NO", one.ended.load());
	assert(reopened && refused && taken && delivered == options.arriving && next && one.ended == 1);
}

// Groups cases on the host's bounds: threads, the upload bound, the groups a feed visits, order, budgets and the post bound
#include "groups_test_support.h"
#include "groups_test_probes.h"

using namespace groups_test_detail;

// Two hosts of 4 loops, 64 groups sending 80 frames each both ways from their own loops, every
// fourth one data: each arrives on its group's loop and in order within its kind.
void threads() {
	constexpr std::uint32_t L = 4;
	constexpr std::uint64_t per_group = 80;  // 60 control frames: within a group's queue before the link is up
	Host one(1, L), two(2, L);
	one.open(addresses({&two}));
	two.open(addresses({&one}));
	struct Seen {
		std::uint64_t control = 0, data = 0;
	};
	std::map<NodeId, std::map<GroupId, Seen>> seen;  // each group's entry is written on its loop only
	std::atomic<std::uint64_t> delivered{0}, misplaced{0}, disordered{0};
	std::vector<GroupId> all;
	for (GroupId g = 1; g <= 64; ++g)
		all.push_back(g);
	for (Host *h : {&one, &two}) {
		h->stores(all);
		for (GroupId g = 1; g <= 64; ++g)
			seen[h->node][g];
		for (std::uint32_t k = 0; k != L; ++k)
			h->transport->on_deliver(k, [h, k, &seen, &delivered, &misplaced, &disordered](const Received &r) {
				if (h->transport->loop_of_group(r.route.group) != k || !h->loops[k]->io.get_executor().running_in_this_thread() ||
					r.route.destination != h->node || r.route.source != r.node)
					++misplaced;
				auto &s = seen.at(h->node).at(r.route.group);
				if (number(r.payload) != (r.data ? s.data++ : s.control++))
					++disordered;
				++delivered;
				return true;
			});
		h->start();
	}
	for (Host *h : {&one, &two}) {
		const NodeId peer = h->node == 1 ? 2 : 1;
		for (std::uint32_t k = 0; k != L; ++k)
			h->post(k, [h, k, peer] {
				std::uint64_t control[65] = {}, data[65] = {};
				for (std::uint64_t i = 0; i != per_group; ++i)
					for (GroupId g = 1; g <= 64; ++g)
						if (h->transport->loop_of_group(g) == k) {
							const bool d = i % 4 == 3;
							h->transport->send(k, LinkLane::Control, d ? FrameKind::data : FrameKind::control, {g, h->node, peer}, peer,
											   number(d ? data[g]++ : control[g]++));
						}
			});
	}
	step("threads: 64 groups' frames both ways");
	// A read posts to each other loop at most once, in any snapshot that loads posts first.
	auto bounded = [](const HostTransportStats &s) {
		const std::uint64_t posts = s.posts;
		return posts <= s.reads * (L - 1);
	};
	const auto start = steady::now();
	while (delivered < 2 * 64 * per_group && ms_since(start) < 20'000) {
		for (Host *h : {&one, &two})
			for (std::uint32_t k = 0; k != L; ++k)
				assert(bounded(h->transport->stats(k)));
		std::this_thread::yield();
	}
	std::uint64_t reads = 0, posts = 0, received = 0;
	for (Host *h : {&one, &two})
		for (std::uint32_t k = 0; k != L; ++k) {
			reads += h->transport->stats(k).reads;
			posts += h->transport->stats(k).posts;
			received += h->transport->stats(k).received;
			assert(bounded(h->transport->stats(k)));
			// One Control connection, on the peer's loop at both ends, whichever end accepted it.
			assert(h->transport->stats(k).links == (k == h->transport->loop_of_node(h->node == 1 ? 2 : 1)));
		}
	std::printf("threads: 2 hosts x %u loops, delivered %llu of %llu, misplaced %llu, out of order %llu; %llu frames in %llu reads, %llu cross-loop posts (%.1f frames a post)\n",
				L, (unsigned long long)delivered.load(), (unsigned long long)(2 * 64 * per_group), (unsigned long long)misplaced.load(),
				(unsigned long long)disordered.load(), (unsigned long long)received, (unsigned long long)reads, (unsigned long long)posts,
				posts ? double(received) * (L - 1) / L / double(posts) : 0.0);
	assert(delivered == 2 * 64 * per_group && !misplaced && !disordered);
	one.stop();
	two.stop();
}

// A control frame waits behind at most `window` bytes of the reader's data, so its gap is that
// window over the reader's delivery rate across the run: up to 1.6 times it (the highest of 216
// probe runs is 1.44, so 11% headroom), never under the 1,000 ms election timeout. On
// macos-15-intel the rate runs 6-26 MiB/s against the nominal 38. A run delivering under two
// windows is a dead connection, not a slow reader.
constexpr std::uint64_t upload_bound_ms(std::uint64_t window, std::uint64_t uploaded, std::uint64_t elapsed_ms) {
	return std::max<std::uint64_t>(1000, uploaded ? window * elapsed_ms * 8 / 5 / uploaded : ~std::uint64_t{0});
}
constexpr bool upload_gap_ok(std::uint64_t gap_ms, std::uint64_t window, std::uint64_t uploaded, std::uint64_t elapsed_ms) {
	return uploaded >= 2 * window && gap_ms < upload_bound_ms(window, uploaded, elapsed_ms);
}
// Recorded runs: probe 44441165298 (a loaded runner: 1.09 s at 8 MiB/s), CI failures 44216299768 and 44264616865.
void upload_bound() {
	assert(upload_gap_ok(1092, 8 << 20, 32 << 20, 4013) && upload_gap_ok(816, 8 << 20, 24 << 20, 4079));
	assert(!upload_gap_ok(3012, 8 << 20, 18 << 20, 4000) && !upload_gap_ok(4019, 8 << 20, 2 << 20, 4000));
	assert(!upload_gap_ok(1000, 8 << 20, 80 << 20, 4000) && "a healthy reader keeps the election timeout");
}
// A2: four groups upload 2 MiB appends of two 1 MiB commands (types.h's command and RPC caps) on
// the Control connection, faster than the receiver reads them (25 ms a MiB, 40 MB/s, on the
// connection's own loop). A follower group's heartbeat every 100 ms and a vote every 300 ms on
// the same connection each arrive within upload_gap_ok's bound: the 1,000 ms election timeout
// for a reader at speed.
bool upload() {
	upload_bound();
	constexpr std::uint32_t L = 2;
	HostTransportOptions options;
	options.window = 8 << 20;
	Host one(1, L), two(2, L);
	one.open(addresses({&two}), options);
	two.open(addresses({&one}), options);
	const auto reader_loop = two.transport->loop_of_node(1), other = 1 - reader_loop;
	const auto uploads = groups_on(L, reader_loop, 4);
	const auto followers = groups_on(L, other, 2);
	for (Host *h : {&one, &two}) {
		h->stores(uploads);
		h->stores(followers);
	}
	std::atomic<std::uint64_t> uploaded{0};
	Beats beats;  // on loop `other`
	two.transport->on_deliver(reader_loop, [&](const Received &r) {
		std::this_thread::sleep_for(std::chrono::microseconds(r.payload.size() * 25'000 / (1 << 20)));
		uploaded += r.payload.size();
		return true;
	});
	two.transport->on_deliver(other, [&](const Received &) {
		beats.beat();
		return true;
	});
	one.start();
	two.start();
	const std::string command(Limits{}.command_bytes, 'c');
	const AppendRequest chunk{1, 1, 0, 0, 0, 0, {{1, 1, EntryKind::Command, command}, {2, 1, EntryKind::Command, command}}};
	const AppendRequest heartbeat{1, 1, 0, 0, 0, 0, {}};
	const VoteRequest vote{2, 0, 0};
	const auto f = one.transport->loop_of_group(followers[0]), v = one.transport->loop_of_group(followers[1]);
	step("upload: the connection comes up");
	warm([&] { one.post(f, [&] { send_message(*one.transport, f, followers[0], 1, 2, Send{2, heartbeat}); }); },
		 [&] { return beats.count > 0; });
	step("upload: 4 s of uploads, heartbeats and votes");
	const auto before = beats.count.load();
	const auto start = steady::now();
	std::vector<std::string> samples;  // every 250 ms: progress, links, host 1's frames, host 2's reads, the sockets, the loops
	LoopProbe loops{&one, &two};
	KernelProbe kernel;
	std::atomic<bool> sampling{true};
	std::thread sampler([&] {
		while (sampling) {
			std::this_thread::sleep_for(250ms);
			char line[256];
			std::snprintf(line, sizeof line, "upload: %5llu ms %6.1f MiB %3llu beats; links %llu/%llu sent %llu dropped %llu reads %llu;",
						  (unsigned long long)ms_since(start), double(uploaded) / (1 << 20), (unsigned long long)(beats.count - before),
						  (unsigned long long)total(one, &HostTransportStats::links), (unsigned long long)total(two, &HostTransportStats::links),
						  (unsigned long long)total(one, &HostTransportStats::sent), (unsigned long long)total(one, &HostTransportStats::dropped),
						  (unsigned long long)total(two, &HostTransportStats::reads));
			samples.push_back(line + sockets({one.port(), two.port()}) + loops.sample() + kernel.sample());
		}
	});
	for (std::int64_t tick = 0; ms_since(start) < 4000; ++tick) {  // signed: see reader()
		for (auto g : uploads) {
			const auto k = one.transport->loop_of_group(g);
			one.post(k, [&, g, k] { send_message(*one.transport, k, g, 1, 2, Send{2, chunk}); });
		}
		one.post(f, [&] { send_message(*one.transport, f, followers[0], 1, 2, Send{2, heartbeat}); });
		if (tick % 3 == 0)
			one.post(v, [&] { send_message(*one.transport, v, followers[1], 1, 2, Send{2, vote}); });
		std::this_thread::sleep_until(start + (tick + 1) * 100ms);
	}
	const auto elapsed = ms_since(start);
	sampling = false;
	sampler.join();
	two.post(other, [&] { beats.beat(); });  // a silence at the end counts
	std::this_thread::sleep_for(100ms);
	step("upload: the hosts stop");
	one.stop();
	two.stop();
	const auto controls = beats.count - before, gap = beats.worst;
	const bool ok = upload_gap_ok(gap, options.window, uploaded, elapsed) && controls >= 40;
	std::printf("upload: %.1f MiB uploaded in %llu ms on the shared connection; %llu heartbeats and votes, longest gap %llu ms %s\n",
				double(uploaded) / (1 << 20), (unsigned long long)elapsed, (unsigned long long)controls, (unsigned long long)gap,
				ok ? "ok" : "FAILS: a follower would start an election");
	if (!ok) {  // what a failure needs: the window, the reader's rate, the bound, then the samples
		std::printf("upload: window %.1f MiB, reader %.1f MiB/s, window/rate %llu ms, bound %llu ms, gap %llu ms, %llu controls\n",
					double(options.window) / (1 << 20), double(uploaded) / (1 << 20) * 1000 / double(elapsed),
					(unsigned long long)(uploaded ? options.window * elapsed / uploaded : 0),
					(unsigned long long)upload_bound_ms(options.window, uploaded, elapsed), (unsigned long long)gap, (unsigned long long)controls);
		for (auto &s : samples)
			std::printf("%s\n", s.c_str());
		loops.spindump().print();
	}
	return ok;
}

// scan: the feed's work per frame. Host 1 stores N groups and sends a control and a data frame
// per group to host 2, for N = 100, 1,000 and 10,000, every group on one loop: the groups both
// hosts' feeds visit per frame they send stay under 2 at each N (a scan per frame grows with N).
void scan() {
	Host one(1, 1), two(2, 1);
	one.open(addresses({&two}));
	two.open(addresses({&one}));
	std::atomic<std::uint64_t> delivered{0};
	two.transport->on_deliver(0, [&](const Received &) {
		++delivered;
		return true;
	});
	one.stores({1});
	two.stores({1});
	one.start();
	two.start();
	step("scan: the connection comes up");
	warm([&] { one.post(0, [&] { one.transport->send(0, LinkLane::Control, FrameKind::control, {1, 1, 2}, 2, "w"); }); },
		 [&] { return delivered > 0; });
	auto totals = [&] {
		std::pair<std::uint64_t, std::uint64_t> r;  // visited, sent
		for (Host *h : {&one, &two}) {
			r.first += h->transport->stats(0).visited;
			r.second += h->transport->stats(0).sent;
		}
		return r;
	};
	GroupId next = 1'000'000;
	std::vector<double> ratios;
	for (std::size_t n : {100, 1'000, 10'000}) {
		std::vector<GroupId> groups;
		for (std::size_t i = 0; i != n; ++i)
			groups.push_back(next++);
		for (Host *h : {&one, &two})
			h->loops[0]->at([&] { h->stores(groups); });
		std::this_thread::sleep_for(100ms);
		const auto before = totals();
		const auto d0 = delivered.load();
		step("scan: " + std::to_string(n) + " groups send");
		one.post(0, [&one, groups] {
			for (auto g : groups)
				for (auto kind : {FrameKind::control, FrameKind::data})
					one.transport->send(0, LinkLane::Control, kind, {g, 1, 2}, 2, std::string(39, 'p'));
		});
		const auto start = steady::now();
		while (delivered != d0 + 2 * n) {
			assert(ms_since(start) < 60'000 && "every frame arrives");
			std::this_thread::sleep_for(1ms);
		}
		for (auto last = totals();;) {  // credit returns, then nothing moves for 100 ms
			std::this_thread::sleep_for(100ms);
			const auto now = totals();
			if (now == last)
				break;
			last = now;
		}
		for (const auto credit_start = steady::now(); one.transport->stats(0).uncredited || two.transport->stats(0).uncredited;) {
			assert(ms_since(credit_start) < 10'000 && "every group's credit returns");
			std::this_thread::sleep_for(1ms);
		}
		const auto after = totals();
		const double visited = double(after.first - before.first), sent = double(after.second - before.second);
		ratios.push_back(visited / sent);
		std::printf("scan: %zu groups: %.0f frames sent, %.0f groups visited, %.3f a frame (%.1f ms)\n", n, sent, visited, ratios.back(),
					double(ms_since(start)));
	}
	one.stop();
	two.stop();
	for (auto r : ratios)
		assert(r < 2 && "groups visited per frame sent stays constant");
}

// order: what a feed hands a connection, as values.
//   Host 1 queues, in one turn of its one loop: data a0 a1, control a0 a1 a2, b0 b1 b2, c0, data
//   b0. Host 2 (one loop: delivery in wire order) gets control first, round robin across the
//   groups ready (a0 b0 c0 a1 b1 a2 b2), then data round robin (a0 b0 a1).
//   Per-group credit: host 2 of 2 loops stalls group a's loop; a's data frames are over its
//   window (64-byte frames, a 100-byte window: one at a time), b's are not stalled. All of b's
//   arrive, exactly one of a's crosses the connection until the stall ends, then a's arrive in
//   order.
void order() {
	using Seen = std::vector<std::string>;
	auto tag = [](GroupId g, bool data, int i) { return std::string(1, char('a' + (g - 1001))) + (data ? "d" : "c") + std::to_string(i); };
	{
		Host one(1, 1), two(2, 1);
		one.open(addresses({&two}));
		two.open(addresses({&one}));
		Seen seen;  // written on host 2's loop
		one.stores({1, 1001, 1002, 1003});
		two.stores({1, 1001, 1002, 1003});
		std::atomic<bool> up{false};
		two.transport->on_deliver(0, [&](const Received &r) {
			if (r.route.group == 1)
				up = true;
			else
				seen.push_back(r.payload);
			return true;
		});
		one.start();
		two.start();
		step("order: the connection comes up");
		warm([&] { one.post(0, [&] { one.transport->send(0, LinkLane::Control, FrameKind::control, {1, 1, 2}, 2, "w"); }); },
			 [&] { return up.load(); });
		std::this_thread::sleep_for(100ms);
		step("order: one turn queues every frame");
		one.post(0, [&] {
			auto send = [&](GroupId g, bool data, int i) {
				one.transport->send(0, LinkLane::Control, data ? FrameKind::data : FrameKind::control, {g, 1, 2}, 2, tag(g, data, i));
			};
			send(1001, true, 0);
			send(1001, true, 1);
			for (int i = 0; i != 3; ++i)
				send(1001, false, i);
			for (int i = 0; i != 3; ++i)
				send(1002, false, i);
			send(1003, false, 0);
			send(1002, true, 0);
		});
		const Seen expected = {"ac0", "bc0", "cc0", "ac1", "bc1", "ac2", "bc2", "ad0", "bd0", "ad1"};
		Seen got;
		for (int i = 0; got.size() < expected.size(); ++i) {
			assert(i < 5000 && "every frame arrives");
			std::this_thread::sleep_for(1ms);
			got = two.loops[0]->at([&] { return seen; });
		}
		std::string line;
		for (auto &s : got)
			line += " " + s;
		std::printf("order: delivered%s\n", line.c_str());
		one.stop();
		two.stop();
		assert(got == expected && "control first, round robin across ready groups");
	}
	{
		HostTransportOptions options;
		options.window = 100;
		Host one(1, 1), two(2, 2);
		one.open(addresses({&two}), options);
		two.open(addresses({&one}), options);
		const auto R = two.transport->loop_of_node(1);
		const GroupId a = groups_on(2, 1 - R, 1)[0], b = groups_on(2, R, 1)[0];
		std::mutex seen_mutex;
		std::map<GroupId, Seen> seen;
		std::atomic<bool> up{false};
		for (std::uint32_t k = 0; k != 2; ++k)
			two.transport->on_deliver(k, [&](const Received &r) {
				if (r.route.group == b && r.payload == "w") {
					up = true;
					return true;
				}
				std::lock_guard hold(seen_mutex);
				seen[r.route.group].push_back(r.payload);
				return true;
			});
		one.stores({a, b});
		two.stores({a, b});
		one.start();
		two.start();
		auto count = [&](GroupId g) {
			std::lock_guard hold(seen_mutex);
			return seen[g].size();
		};
		step("order: credit: the connection comes up");
		warm([&] { one.post(0, [&] { one.transport->send(0, LinkLane::Control, FrameKind::control, {b, 1, 2}, 2, "w"); }); },
			 [&] { return up.load(); });
		std::promise<void> release;
		auto stalled = release.get_future().share();
		two.post(1 - R, [stalled] { stalled.wait(); });
		std::this_thread::sleep_for(50ms);
		const std::uint64_t received = two.transport->stats(R).received;
		step("order: credit: a's loop stalls; a and b each queue 3 data frames over the window");
		one.post(0, [&] {
			for (int i = 0; i != 3; ++i)
				for (auto g : {a, b}) {
					std::string payload(39, 'p');
					payload[0] = char('0' + i);
					one.transport->send(0, LinkLane::Control, FrameKind::data, {g, 1, 2}, 2, payload);
				}
		});
		for (int i = 0; count(b) < 3; ++i) {
			assert(i < 5000 && "b's frames arrive while a's loop stalls");
			std::this_thread::sleep_for(1ms);
		}
		std::this_thread::sleep_for(300ms);
		const std::uint64_t crossed = two.transport->stats(R).received - received;
		const auto a_during = count(a);
		release.set_value();
		for (int i = 0; count(a) < 3; ++i) {
			assert(i < 5000 && "a's frames arrive once its loop runs");
			std::this_thread::sleep_for(1ms);
		}
		std::string a_order;
		{
			std::lock_guard hold(seen_mutex);
			for (auto &p : seen[a])
				a_order += p[0];
			for (auto &p : seen[b])
				a_order += p[0];
		}
		std::printf("order: credit: while a's loop stalled, b delivered 3, a %zu, frames crossing %llu (3 of b's, 1 of a's); then a and b in order: %s\n",
					a_during, (unsigned long long)crossed, a_order.c_str());
		one.stop();
		two.stop();
		assert(a_during == 0 && crossed == 4 && a_order == "012012" && "credit is per group");
	}
}

// budgets: with default options the window holds two of the largest data frames (an append of
// rpc_bytes, header included) and the data queue four, counted as the wire carries them. Host 2
// holds g's loop; node 1 sends g two such frames, then five more: the window takes two
// (`uncredited` is two whole frames), the queue four, the seventh is dropped, and once g's loop
// runs the six arrive in order.
void budgets() {
	const auto frame = data_frame_bound();
	assert(frame - frame_header >= Limits{}.rpc_bytes && "an rpc_bytes frame fits wherever the largest does");
	Host one(1, 1), two(2, 2);  // one's group loop holds its Control connection: no post between loops
	one.open(addresses({&two}));
	two.open(addresses({&one}));
	const auto reading = two.transport->loop_of_node(1), held = 1 - reading;
	const GroupId g = groups_on(2, held, 1)[0];
	one.stores({g});
	two.stores({g});
	std::mutex mutex;
	std::vector<std::uint64_t> got;
	std::atomic<std::uint64_t> warmed{0};
	two.transport->on_deliver(held, [&](const Received &r) {
		if (!r.data) {
			++warmed;
		} else {
			std::lock_guard lock(mutex);
			got.push_back(number(r.payload));
		}
		return true;
	});
	one.start();
	two.start();
	auto send = [&](std::uint64_t from, std::uint64_t to) {
		one.loops[0]->at([&] {
			for (auto i = from; i != to; ++i)
				one.transport->send(0, LinkLane::Control, FrameKind::data, {g, 1, 2}, 2, number(i) + std::string(frame - frame_header - 8, 'd'));
		});
		one.loops[0]->at([] {});  // the flush ran: what the queue took is queued, and the window's frames sent
	};
	auto dropped = [&] { return total(one, &HostTransportStats::dropped); };
	step("budgets: the connection comes up");
	warm([&] { one.post(0, [&] { one.transport->send(0, LinkLane::Control, FrameKind::control, {g, 1, 2}, 2, "w"); }); },
		 [&] { return warmed > 0; });
	std::promise<void> resume;
	two.post(held, [ready = resume.get_future().share()] { ready.wait(); });

	step("budgets: g's loop held on host 2; node 1 sends two frames of " + std::to_string(frame) + " B");
	send(0, 2);
	const bool two_out = until([&] { return one.transport->stats(0).uncredited == 2 * frame; }, 10'000);
	const auto out1 = one.transport->stats(0).uncredited.load(), dropped1 = dropped();
	step("budgets: five more");
	send(2, 7);
	std::this_thread::sleep_for(200ms);
	const auto out2 = one.transport->stats(0).uncredited.load(), dropped2 = dropped();
	resume.set_value();
	const bool six = until(
		[&] {
			std::lock_guard lock(mutex);
			return got.size() >= 6;
		},
		10'000);
	const bool credited = until([&] { return one.transport->stats(0).uncredited == 0; }, 10'000);
	std::this_thread::sleep_for(200ms);  // a seventh would arrive here
	std::vector<std::uint64_t> arrived;
	{
		std::lock_guard lock(mutex);
		arrived = got;
	}
	std::string order;
	for (auto n : arrived)
		order += std::to_string(n);
	std::printf("budgets: frame %llu B, window %llu, data queue %llu; uncredited after two frames %llu (want %llu), after five more %llu, "
				"dropped %llu then %llu (want 0, 1); delivered %s; credit back %s; overrun at host 2 %llu\n",
				(unsigned long long)frame, (unsigned long long)HostTransportOptions{}.window, (unsigned long long)HostTransportOptions{}.data_queue,
				(unsigned long long)out1, (unsigned long long)(2 * frame), (unsigned long long)out2, (unsigned long long)dropped1,
				(unsigned long long)dropped2, order.c_str(), credited ? "yes" : "NO", (unsigned long long)total(two, &HostTransportStats::overrun));
	one.stop();
	two.stop();
	assert(two_out && out1 == 2 * frame && "two of the largest data frames fit the window");
	assert(out2 == 2 * frame && dropped1 == 0 && dropped2 == 1 && "four fit the data queue, a fifth does not");
	assert(six && credited && order == "012345" && total(two, &HostTransportStats::overrun) == 0);
}

// post-bound: a group loop's frames posted to its bulk loop hold at most what the connection's
// queues admit (data_queue bytes, control_queue frames) until that loop queues them. With host 1's
// bulk loop held, g's sender on its group loop takes four data frames and eight control frames,
// and drops the rest (counted on the group loop, none on the bulk loop); once the bulk loop runs,
// those arrive in order and the sender takes as many again.
void post_bound() {
	constexpr std::size_t payload = 64 * 1024;
	HostTransportOptions options;
	options.window = 2 * (payload + frame_header);
	options.data_queue = 4 * (payload + frame_header);
	options.control_queue = 8;
	Host one(1, 1), two(2, 1);  // loop 0 runs g, loop 1 is the bulk loop
	one.open(addresses({&two}), options);
	two.open(addresses({&one}), options);
	const GroupId g = 1000;
	one.stores({g});
	two.stores({g});
	std::mutex mutex;
	std::string got;  // "d<n> " and "c<n> " as host 2 delivers them
	std::atomic<std::uint64_t> warmed{0}, delivered{0};
	two.transport->on_deliver(0, [&](const Received &r) {
		if (r.payload.size() < 8) {
			++warmed;
			return true;
		}
		std::lock_guard lock(mutex);
		got += (r.data ? "d" : "c") + std::to_string(number(r.payload)) + " ";
		++delivered;
		return true;
	});
	one.start();
	two.start();
	auto send = [&](std::initializer_list<std::uint64_t> data, std::initializer_list<std::uint64_t> control) {
		one.loops[0]->at([&] {
			for (auto i : data)
				one.transport->send(0, LinkLane::Bulk, FrameKind::data, {g, 1, 2}, 2, number(i) + std::string(payload - 8, 'd'));
			for (auto i : control)
				one.transport->send(0, LinkLane::Bulk, FrameKind::control, {g, 1, 2}, 2, number(i));
		});
	};
	auto settle = [&] {  // the bulk loop queued what was posted, then the group loop released it
		one.loops[1]->at([] {});
		one.loops[0]->at([] {});
	};
	step("post-bound: the Bulk connection comes up");
	warm([&] { one.post(0, [&] { one.transport->send(0, LinkLane::Bulk, FrameKind::control, {g, 1, 2}, 2, "w"); }); },
		 [&] { return warmed > 0; });
	settle();
	const auto group0 = one.transport->stats(0).dropped.load(), bulk0 = one.transport->stats(1).dropped.load();
	std::promise<void> resume;
	one.post(1, [ready = resume.get_future().share()] { ready.wait(); });

	step("post-bound: host 1's bulk loop held; g sends 6 data and 10 control frames, then 1 and 1 more");
	send({0, 1, 2, 3, 4, 5}, {0, 1, 2, 3, 4, 5, 6, 7, 8, 9});
	const auto stopped = one.transport->stats(0).dropped - group0;
	send({6}, {10});
	const auto held = one.transport->stats(0).dropped - group0;
	resume.set_value();
	const bool first = until([&] { return delivered >= 12; }, 10'000);
	settle();
	std::string before;
	{
		std::lock_guard lock(mutex);
		before = got;
	}
	step("post-bound: the bulk loop runs; g sends 4 data and 8 control frames");
	send({7, 8, 9, 10}, {11, 12, 13, 14, 15, 16, 17, 18});
	const bool second = until([&] { return delivered >= 24; }, 10'000);
	std::this_thread::sleep_for(200ms);  // a dropped frame would arrive here
	settle();
	const auto resumed = one.transport->stats(0).dropped - group0, bulk = one.transport->stats(1).dropped - bulk0;
	std::string after;
	{
		std::lock_guard lock(mutex);
		after = got.substr(before.size());
	}
	std::printf("post-bound: while held the group loop dropped %llu (want 4), then %llu (want 6); after it ran %llu (want 6), the bulk loop %llu (want 0)\n"
				"  delivered while held: %s\n  delivered after: %s\n",
				(unsigned long long)stopped, (unsigned long long)held, (unsigned long long)resumed, (unsigned long long)bulk,
				before.c_str(), after.c_str());
	one.stop();
	two.stop();
	assert(stopped == 4 && held == 6 && bulk == 0 && "the sender stops at the bound");
	assert(first && before == "c0 c1 c2 c3 c4 c5 c6 c7 d0 d1 d2 d3 " && "what it took arrives, control first");
	assert(second && resumed == 6 && after == "c11 c12 c13 c14 c15 c16 c17 c18 d7 d8 d9 d10 " && "it resumes once its posts are queued");
}

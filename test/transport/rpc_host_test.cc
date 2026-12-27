// The RPC lane on the host transport's Bulk connection, over loopback with the TLS fixture, every
// loop on its own thread (docs/mechanisms/rpc-lane.md, On Bulk):
//   calls       deadlines and cancels over shared connections: a caller's deadline ends the
//               server's call, a cancel mid-stream ends both ends once, and every pool is back to 0
//   group-full  a group whose receiving loop is held fills its credit on Bulk; calls on the
//               same connection keep their latency (control: rpc-shared-credit)
//   call-full   a call whose server never reads fills its credit and pool; another group's
//               heartbeats keep every gap under the 1,000 ms election timeout
//   lane-only   two nodes that share no group: a streamed call dials Bulk alone, completes, and
//               no group's counter moves; Incoming::deadline is receipt + min(timeout_ms,
//               max_call_deadline) for a call below and one above the cap
//   stream      a 32 MiB request streams under the lane's credit (the sender's queued bytes within
//               one window) while heartbeats on Control keep every gap under 1,000 ms plus the
//               host's lag (control: rpc-past-credit)
//   local-throw a handler and a body consumer that throw fail their own call handler_failed; the
//               Bulk connection, a group's frames on it and the next call go on (control:
//               local-throw-closes)
//   stalled-peer a peer that stops reading holds at most its connection's queue of the host's
//               rpc_outgoing_bytes, so a call to another peer goes on (A3; control: rpc-no-queue-cap);
//               once it resumes, a send held 6 s against a 15 s dead_after keeps its calls
//               (control: stalled-peer-default-dead)
//   hold        T3: hold(node) keeps a lane-only Bulk connection past lane_idle; release drains
//               it, Drain then close_notify (control: hold-ignored)
//   idle-race   D7, T8: host 1's lane_idle drains the connection while host 2, its loop held, starts
//               calls on it: each ends ok or not_processed, never connection_aborted, and the next
//               call dials again (control: rpc-no-drain)
//   shutdown    T8: drain() with a 4 MiB echo in flight: it completes, a new call ends
//               not_processed, and the Bulk connection closes gracefully
//   fetch       D8, A4: fetch is method 1. Beside 4 groups uploading 1 MiB data frames on the same
//               Bulk connection, a 16 MiB fetch arrives exact while heartbeats on Control keep
//               every gap under 1,000 ms plus the host's lag, its replies built before the loops
//               start; a missing name, a reader that throws, a reply over this host's fetch_bytes
//               and a fifth concurrent fetch end as D8's table says, and the 16 MiB fetched again
//               arrives exact; then
//               fetch-dead: host 2's bulk loop held past host 1's dead_after ends its Bulk link
//               with three fetches on it, and each is asked again and ends as it would have
//               (control: fetch-not-asked-again); then each way a connection ends under a fetch
//               (rpc-lane.md's table): fetch-waiting, fetch-partial, fetch-twice, fetch-gone, fetch-unverified,
//               fetch-removed and fetch-oversize, each runnable alone for its control
//   fetch-stall fetch's first part with one 16 KB record of host 2's held 3 s in SSL_write (macOS's
//               sosend M_WAIT sleep), beside 256 MiB of uploads: the bulk loop waits,
//               heartbeats keep the same bound
//               (control: bulk-on-group-loops)
//   bulk-loops  the Events table of host-transport.md's Bulk loops as values: where each end's
//               links, a call's events, the handler and the reader run; host 2's stop ends a call
//               connection_aborted and reports node 2 gone on group loops only; remove_node mid
//               fetch; a Bulk link that ends dead re-queues a group's frames; stop() and drain()
//               while a bulk loop is held in a send; a Bulk link replaced by another boot of its
//               node ends its call connection_aborted (controls: bulk-on-group-loops, accept-by-node,
//               remove-control-only, skip-boot-recheck)
//   reader      T5: with host 2's other loop held 2 s, calls whose frames its connection's loop
//               reads keep their latency (control: lane-via-other-loop)
//   stop-drain  F18, D102: host 2 runs in a child process that stops itself (SIGSTOP) inside its
//               reader; host 1's fetch ends timed_out, and after SIGCONT the late reply drains
//               over the same connection and the next fetch succeeds on it (control:
//               forget-is-violation, the never-drain mutant)
//   consensus_transport_rpc_host_test <fixture dir> case
#include "rpc_hosts.h"
#include <csignal>
#include <cstring>
#include <spawn.h>
#include <sys/wait.h>

extern char **environ;

namespace {
// The generated byte at `offset` of every test stream.
char byte_at(std::uint64_t offset) { return char((offset * 2654435761u) >> 13); }
std::string bytes_at(std::uint64_t offset, std::size_t n) {
	std::string s(n, '\0');
	for (std::size_t i = 0; i != n; ++i)
		s[i] = byte_at(offset + i);
	return s;
}

// One end's stream of a call: written within the peer's credit, each time credit arrives.
struct Writer {
	HostTransport *transport = nullptr;
	RpcCall call;
	std::uint64_t total = 0, sent = 0, limit = ~std::uint64_t{0};  // limit: where the writer stops
	std::atomic<bool> failed{false};
	void pump() {
		try {
			while (sent < std::min(total, limit)) {
				const auto n = std::min<std::uint64_t>(transport->sendable(call), std::min(total, limit) - sent);
				if (!n)
					return;
				transport->write(call, bytes_at(sent, n), sent + n == total);
				sent += n;
			}
		} catch (const std::exception &e) {
			std::printf("write failed: %s\n", e.what());
			failed = true;
		}
	}
};

// One call's state as the test sees it, at either end.
struct Seen {
	std::atomic<bool> done{false};
	std::atomic<int> ends{0};
	rpc::Status status;
	std::atomic<std::uint64_t> received{0}, mismatched{0};
	steady::time_point started = steady::now(), finished;
	Writer out;
};
// Takes the peer's stream, checks each byte against the generator, and consumes it at once.
rpc::Events checking(HostTransport &t, std::shared_ptr<Seen> seen, std::function<void(bool)> on_end = {}) {
	rpc::Events e;
	e.body = [&t, seen, on_end](std::string_view bytes, bool end) {
		for (std::size_t i = 0; i != bytes.size(); ++i)
			seen->mismatched += bytes[i] != byte_at(seen->received + i);
		seen->received += bytes.size();
		t.consume(seen->out.call, bytes.size());
		if (on_end)
			on_end(end);
	};
	e.credit = [seen] { seen->out.pump(); };
	e.done = [seen](const rpc::Status &s) {
		seen->status = s;
		seen->finished = steady::now();
		++seen->ends;
		seen->done = true;
	};
	return e;
}

// The methods host 2 serves: 7 echoes a request of its total back once read; 8 never reads nor
// answers; 9 reads its request and answers 8 bytes, its length.
constexpr rpc::MethodId echo = 7, hang = 8, sink = 9;
struct Server {
	std::mutex mutex;
	std::vector<std::shared_ptr<Seen>> calls;
	void install(HostTransport &t) {
		for (auto method : {echo, hang, sink})
			t.handle(method, [this, &t, method](RpcCall c, const rpc::Incoming &in) -> std::optional<rpc::Events> {
				auto seen = std::make_shared<Seen>();
				seen->out.transport = &t;
				seen->out.call = c;
				{
					std::lock_guard hold(mutex);
					calls.push_back(seen);
				}
				if (method == hang) {
					rpc::Events e;
					e.body = [](std::string_view, bool) {};
					e.done = [seen](const rpc::Status &s) {
						seen->status = s;
						++seen->ends;
						seen->done = true;
					};
					return e;
				}
				const auto total = in.total;
				return checking(t, seen, [&t, seen, method, total](bool end) {
					if (!end)
						return;
					seen->out.total = method == echo ? total : 0;
					if (method == sink) {
						std::string n;
						kronuz::journal::put64(n, seen->received);
						t.total(seen->out.call, 8);
						t.write(seen->out.call, n, true);
						return;
					}
					t.total(seen->out.call, total);
					seen->out.pump();
				});
			});
	}
	std::shared_ptr<Seen> last() {
		std::lock_guard hold(mutex);
		return calls.empty() ? nullptr : calls.back();
	}
};

// Starts a call from host `from` to node `to`, streaming `total` request bytes; its state.
std::shared_ptr<Seen> start_call(Host &from, NodeId to, rpc::MethodId method, std::uint64_t total, std::chrono::milliseconds deadline,
							 std::uint64_t limit = ~std::uint64_t{0}) {
	auto seen = std::make_shared<Seen>();
	from.at(to, [&] {
		auto &t = *from.transport;
		const auto inline_bytes = std::min<std::uint64_t>(total, 1024);
		seen->out.transport = &t;
		seen->out.total = total;
		seen->out.sent = inline_bytes;
		seen->out.limit = limit;
		seen->started = steady::now();
		seen->out.call = t.call(to, method, {.deadline = rpc::Clock::now() + deadline, .total = total}, bytes_at(0, inline_bytes),
								checking(t, seen));
		seen->out.pump();
		return 0;
	});
	return seen;
}
bool pools_empty(Host &h) {
	auto &t = *h.transport;
	return !t.serving_pool().used() && !t.calling_pool().used() && !t.outgoing_pool().used();
}

void watchdog(std::chrono::seconds limit) {
	std::thread([limit] {
		std::this_thread::sleep_for(limit);
		std::printf("HUNG after %llds\n", (long long)limit.count());
		std::fflush(stdout);
		std::_Exit(3);
	}).detach();
}

bool calls() {
	Host one(1, 4), two(2, 4);
	Server server;
	one.open(addresses({&two}));
	two.open(addresses({&one}));
	server.install(*two.transport);
	const auto g = groups_on(4, 1, 1)[0];
	one.stores({g});
	two.stores({g});
	one.start();
	two.start();
	bool ok = true;
	auto check = [&](bool value, const char *what) {
		std::printf("calls: %s: %s\n", what, value ? "ok" : "FAILED");
		ok &= value;
	};
	// A group frame on Control, so the lane shares the nodes' connections with a group.
	one.post(one.transport->loop_of_group(g), [&] {
		one.transport->send(one.transport->loop_of_group(g), LinkLane::Control, FrameKind::control, {g, 1, 2}, 2, "hello");
	});
	auto a = start_call(one, 2, echo, 1 << 20, 10s);
	check(until([&] { return a->done.load(); }, 10s), "a streamed 1 MiB echo completes");
	check(a->status.outcome == rpc::Outcome::ok && a->received == 1 << 20 && !a->mismatched, "its response is the request, byte for byte");

	auto b = start_call(one, 2, hang, 64, 300ms);
	check(until([&] { return b->done.load(); }, 5s), "a call past its deadline ends");
	const auto served_b = server.last();
	check(until([&] { return served_b && served_b->done.load(); }, 5s), "its server's call ends too");
	std::printf("calls: deadline 300 ms: the caller ended after %llu ms with outcome %d code %u; the server with outcome %d code %u\n",
				(unsigned long long)std::chrono::duration_cast<std::chrono::milliseconds>(b->finished - b->started).count(),
				int(b->status.outcome), b->status.code, int(served_b->status.outcome), served_b->status.code);
	check(b->status.code == std::uint32_t(rpc::Code::deadline_exceeded) &&
			  served_b->status.code == std::uint32_t(rpc::Code::deadline_exceeded),
		  "both ends name deadline_exceeded");

	auto c = start_call(one, 2, sink, 8 << 20, 10s, 1 << 20);  // the writer stops after 1 MiB of 8
	check(until([&] {
		return one.at(2, [&] { return c->out.sent; }) == 1 << 20 && server.last() != served_b && server.last()->received >= 512 << 10;
	}, 10s), "a streamed request is mid-way");
	const auto served_c = server.last();
	one.at(2, [&] {
		one.transport->stop(c->out.call, rpc::Code::cancelled, "enough");
		return 0;
	});
	check(until([&] { return c->done && served_c->done; }, 5s), "a cancel mid-stream ends both ends");
	std::this_thread::sleep_for(200ms);
	check(c->ends == 1 && served_c->ends == 1 && c->status.outcome == rpc::Outcome::cancel &&
			  served_c->status.outcome == rpc::Outcome::cancel && served_c->status.code == std::uint32_t(rpc::Code::cancelled) &&
			  served_c->status.text == "enough",
		  "each end once, as cancelled");
	check(until([&] { return pools_empty(one) && pools_empty(two); }, 2s), "every pool is back to 0");
	std::printf("calls: high water serving %zu calling %zu outgoing %zu; lane frames out %llu\n",
				two.transport->serving_pool().high_water(), one.transport->calling_pool().high_water(),
				one.transport->outgoing_pool().high_water(), (unsigned long long)one.lane(&LaneStats::frames_out));
	// b ends cancel when the caller's timer fires first, error when a late fire's extension (T7)
	// lets the server's Error arrive first: the lane counts what each call's done saw.
	std::uint64_t seen[rpc::outcomes] = {};
	for (const auto *call : {a.get(), b.get(), c.get()})
		++seen[std::size_t(call->status.outcome)];
	bool counted = two.lane(&LaneStats::served) == 3;
	for (std::size_t o = 0; o != rpc::outcomes; ++o)
		counted &= one.ended(rpc::Outcome(o)) == seen[o];
	std::printf("calls: ended ok %llu error %llu cancel %llu; served %llu\n", (unsigned long long)one.ended(rpc::Outcome::ok),
				(unsigned long long)one.ended(rpc::Outcome::error), (unsigned long long)one.ended(rpc::Outcome::cancel),
				(unsigned long long)two.lane(&LaneStats::served));
	check(counted, "the lane counts each call by outcome");
	one.stop();
	two.stop();
	return ok;
}

// reader_test's shape for the lane: group 1's receiving loop is held while its sender fills the
// group's credit on Bulk; small calls on the same Bulk connection keep their latency.
bool group_full() {
	constexpr std::uint32_t L = 4;
	Host one(1, L), two(2, L);
	Server server;
	one.open(addresses({&two}));
	two.open(addresses({&one}));
	server.install(*two.transport);
	const auto reading = two.transport->loop_of_node(1);
	const auto g1 = groups_on(L, (reading + 1) % L, 1)[0];
	one.stores({g1});
	two.stores({g1});
	std::atomic<std::uint64_t> delivered{0};
	two.transport->on_deliver((reading + 1) % L, [&](const Received &) {
		++delivered;
		return true;
	});
	one.start();
	two.start();
	auto warm = start_call(one, 2, echo, 64, 10s);
	if (!until([&] { return warm->done.load(); }, 10s))
		return false;
	const auto sender = one.transport->bulk_loop_of_node(2), at = one.transport->loop_of_group(g1);
	std::atomic<bool> held{true};
	two.post((reading + 1) % L, [&] {
		while (held)
			std::this_thread::sleep_for(1ms);
	});
	one.post(at, [&] {
		for (int i = 0; i != 100; ++i)
			one.transport->send(at, LinkLane::Bulk, FrameKind::data, {g1, 1, 2}, 2, std::string(64 * 1024, 'g'));
	});
	// The window less one frame: the next 64 KiB frame no longer fits. The loop stays held until the
	// calls end, so what the credit holds does not depend on how long this thread waits.
	const bool full = until([&] { return one.transport->stats(sender).uncredited > (4u << 20) - (64u << 10) - frame_header; }, 30s);
	const auto uncredited = one.transport->stats(sender).uncredited.load();
	// 15 calls 50 ms apart: none of the group's frames is delivered meanwhile. Each may take
	// 250 ms plus what the host kept this process from running.
	Lag lag;
	std::uint64_t worst = 0, done = 0;
	for (int i = 0; i != 15; ++i) {
		auto c = start_call(one, 2, echo, 64, 10s);
		if (until([&] { return c->done.load(); }, 30s) && c->status.outcome == rpc::Outcome::ok) {
			++done;
			worst = std::max<std::uint64_t>(worst, std::chrono::duration_cast<std::chrono::milliseconds>(c->finished - c->started).count());
		} else
			break;
		std::this_thread::sleep_for(50ms);
	}
	const auto stalled = delivered.load();
	const auto lagged = lag.stop();
	const auto bound = 250 + lagged;
	held = false;
	until([&] { return delivered == 100; }, 30s);
	one.stop();
	two.stop();
	const bool ok = full && done == 15 && stalled == 0 && worst < bound && delivered == 100;
	std::printf("group-full: group 1's credit full (%s, %llu bytes uncredited as the calls began); %llu of 15 calls, largest latency %llu ms of %llu allowed (250 plus the host's %llu ms of lag); group 1 delivered %llu as the calls ended, %llu of 100 after %s\n",
				full ? "yes" : "no", (unsigned long long)uncredited, (unsigned long long)done, (unsigned long long)worst,
				(unsigned long long)bound, (unsigned long long)lagged, (unsigned long long)stalled,
				(unsigned long long)delivered.load(), ok ? "ok" : "FAILED");
	return ok;
}

// A call whose server never reads holds its credit and pool bytes; group 2's heartbeats on
// Control keep every gap under the election timeout.
bool call_full() {
	constexpr std::uint32_t L = 4;
	Host one(1, L), two(2, L);
	Server server;
	one.open(addresses({&two}));
	two.open(addresses({&one}));
	server.install(*two.transport);
	const auto g2 = groups_on(L, two.transport->loop_of_node(1), 1)[0];
	one.stores({g2});
	two.stores({g2});
	Beats beats;
	two.transport->on_deliver(two.transport->loop_of_group(g2), [&](const Received &) {
		beats.beat();
		return true;
	});
	one.start();
	two.start();
	const auto hb = one.transport->loop_of_group(g2);
	auto heartbeat = [&] { one.post(hb, [&] { one.transport->send(hb, LinkLane::Control, FrameKind::control, {g2, 1, 2}, 2, "beat"); }); };
	if (!until([&] { heartbeat(); return beats.count > 0; }, 10s))
		return false;
	auto c = start_call(one, 2, hang, 64 << 20, 30s);
	const bool full = until([&] { return two.transport->serving_pool().used() >= 4u << 20 && one.at(2, [&] { return one.transport->sendable(c->out.call); }) == 0; }, 5s);
	const auto before = beats.count.load();
	beats.worst = 0;
	Lag lag;
	const auto start = steady::now();
	for (std::int64_t tick = 0; ms_since(start) < 3000; ++tick) {
		heartbeat();
		std::this_thread::sleep_until(start + (tick + 1) * 100ms);
	}
	std::this_thread::sleep_for(150ms);
	const auto lagged = lag.stop();
	const std::size_t held = two.transport->serving_pool().used();
	const std::uint64_t sent = one.at(2, [&] { return c->out.sent; });
	one.at(2, [&] {
		one.transport->stop(c->out.call, rpc::Code::cancelled);
		return 0;
	});
	const bool freed = until([&] { return pools_empty(two); }, 2s);
	one.stop();
	two.stop();
	const auto bound = 1000 + lagged;
	const bool ok = full && beats.worst < bound && beats.count - before >= 25 && freed;
	std::printf("call-full: the unread call sent %llu bytes, its server holds %zu bytes of serving pool; group 2 got %llu heartbeats, longest gap %llu ms of %llu allowed (1000 plus the host's %llu ms of lag); pool freed after the cancel: %s %s\n",
				(unsigned long long)sent, held, (unsigned long long)(beats.count - before), (unsigned long long)beats.worst, (unsigned long long)bound,
				(unsigned long long)lagged,
				freed ? "yes" : "no", ok ? "ok" : "FAILED");
	return ok;
}

// Two nodes that share no group: a call dials Bulk alone and no group's counter moves.
// What the probe method's handler saw of a served call: its Incoming::deadline and the clock then.
struct Deadlines {
	static constexpr rpc::MethodId probe = 12;
	std::mutex mutex;
	std::vector<std::pair<rpc::Clock::time_point, rpc::Clock::time_point>> seen;
	void install(HostTransport &t) {
		t.handle(probe, [this](RpcCall, const rpc::Incoming &in) -> std::optional<rpc::Events> {
			const auto at = rpc::Clock::now();
			std::lock_guard hold(mutex);
			seen.emplace_back(in.deadline, at);
			return rpc::Events{};
		});
	}
	std::size_t count() {
		std::lock_guard hold(mutex);
		return seen.size();
	}
};
// Incoming::deadline is receipt + min(timeout_ms, max_call_deadline) (host 2's cap is 2 s): a 1 s
// call gets 1 s, a 10 s call the cap, each within [the call's start + span - 0.5 s, the handler's clock + span].
bool incoming_deadline(Host &one, Deadlines &d) {
	bool ok = true;
	for (const auto [timeout, span] : {std::pair{1000ms, 1000ms}, std::pair{10000ms, 2000ms}}) {
		const auto before = rpc::Clock::now();
		const auto n = d.count();
		start_call(one, 2, Deadlines::probe, 0, timeout);
		if (!until([&] { return d.count() > n; }, 10s))
			return false;
		std::lock_guard hold(d.mutex);
		const auto [deadline, at] = d.seen.back();
		const bool within = deadline >= before + span - 500ms && deadline <= at + span;
		std::printf("incoming-deadline: a %lld ms call is served until %lld ms after it started; the span is %lld ms %s\n",
					(long long)timeout.count(), (long long)std::chrono::duration_cast<std::chrono::milliseconds>(deadline - before).count(),
					(long long)span.count(), within ? "ok" : "FAILED");
		ok &= within;
	}
	return ok;
}
bool lane_only() {
	Host one(1, 2), two(2, 2);
	Server server;
	one.open(addresses({&two}));
	HostTransportOptions capped;
	capped.rpc.lane.max_call_deadline = 2s;
	two.open(addresses({&one}), capped);
	server.install(*two.transport);
	Deadlines deadlines;
	deadlines.install(*two.transport);
	one.start();
	two.start();
	auto c = start_call(one, 2, echo, 256 << 10, 10s);
	const bool done = until([&] { return c->done.load(); }, 10s);
	const auto links = one.total(&HostTransportStats::links) + two.total(&HostTransportStats::links);
	const auto groups = one.total(&HostTransportStats::sent) + one.total(&HostTransportStats::received) +
						two.total(&HostTransportStats::sent) + two.total(&HostTransportStats::received) +
						one.total(&HostTransportStats::uncredited) + two.total(&HostTransportStats::uncredited);
	const bool ok = done && c->status.outcome == rpc::Outcome::ok && c->received == 256 << 10 && !c->mismatched &&
					links == 2 && !groups && two.lane(&LaneStats::served) == 1 && one.lane(&LaneStats::calls) == 1;
	std::printf("lane-only: the call ended %d with %llu of %u bytes, %llu mismatched; links %llu (Bulk at each end); group frames sent and received %llu; lane frames out %llu in %llu %s\n",
				int(c->status.outcome), (unsigned long long)c->received, 256u << 10, (unsigned long long)c->mismatched,
				(unsigned long long)links, (unsigned long long)groups, (unsigned long long)one.lane(&LaneStats::frames_out),
				(unsigned long long)two.lane(&LaneStats::frames_in), ok ? "ok" : "FAILED");
	const bool deadline_ok = incoming_deadline(one, deadlines);
	one.stop();
	two.stop();
	return ok && deadline_ok;
}

// A 32 MiB request streams on Bulk under the lane's credit while heartbeats go on Control.
bool stream() {
	constexpr std::uint32_t L = 2;
	constexpr std::uint64_t body = 32 << 20;
	Host one(1, L), two(2, L);
	Server server;
	one.open(addresses({&two}));
	two.open(addresses({&one}));
	server.install(*two.transport);
	const auto g = groups_on(L, two.transport->loop_of_node(1), 1)[0];
	one.stores({g});
	two.stores({g});
	Beats beats;
	two.transport->on_deliver(two.transport->loop_of_group(g), [&](const Received &) {
		beats.beat();
		return true;
	});
	one.start();
	two.start();
	const auto hb = one.transport->loop_of_group(g);
	std::uint64_t posted = 0;
	auto heartbeat = [&] { ++posted; one.post(hb, [&] { one.transport->send(hb, LinkLane::Control, FrameKind::control, {g, 1, 2}, 2, "beat"); }); };
	if (!until([&] { heartbeat(); return beats.count > 0; }, 10s))
		return false;
	beats.worst = 0;
	Lag lag;
	const auto start = steady::now();
	auto c = start_call(one, 2, sink, body, 60s);
	for (std::int64_t tick = 0; !c->done && ms_since(start) < 60'000; ++tick) {
		heartbeat();
		std::this_thread::sleep_until(start + (tick + 1) * 100ms);
	}
	const auto elapsed = std::max<std::uint64_t>(1, ms_since(start));
	// Control is in order: once a heartbeat posted after the stream arrives, every delayed one has.
	heartbeat();
	const bool arrived = until([&] { return beats.count >= posted; }, 10s);
	const auto lagged = lag.stop();
	const auto served = server.last();
	const auto window = HostTransportOptions{}.rpc.lane.window;
	const auto serving = two.transport->serving_pool().high_water(), outgoing = one.transport->outgoing_pool().high_water();
	const auto bound = 1000 + lagged;
	const bool ok = c->done && c->status.outcome == rpc::Outcome::ok && !c->out.failed && served && served->received == body &&
					!served->mismatched && arrived && beats.worst < bound && serving <= window && outgoing <= window;  // queued within one credit
	std::printf("stream: %llu MiB in %llu ms (%.1f MB/s), outcome %d, the server read %llu bytes, %llu mismatched; heartbeats' longest gap %llu ms of %llu allowed (1000 plus the host's %llu ms of lag), the last %s; serving high water %zu (window %zu), outgoing %zu %s\n",
				(unsigned long long)(body >> 20), (unsigned long long)elapsed, double(body) / 1e3 / double(elapsed),
				int(c->status.outcome), (unsigned long long)(served ? served->received.load() : 0),
				(unsigned long long)(served ? served->mismatched.load() : 0), (unsigned long long)beats.worst, (unsigned long long)bound,
				(unsigned long long)lagged, arrived ? "arrived" : "LOST", serving, window, outgoing,
				ok ? "ok" : "FAILED");
	one.stop();
	two.stop();
	return ok;
}
// Local code that throws is this end's fault: a handler acting outside its events (total() before
// its call exists) and a body consumer that throws each fail their call alone.
bool local_throw() {
	Host one(1, 2), two(2, 2);
	Server server;
	one.open(addresses({&two}));
	two.open(addresses({&one}));
	server.install(*two.transport);
	constexpr rpc::MethodId early = 10, throwing = 11;
	auto &t2 = *two.transport;
	t2.handle(early, [&t2](RpcCall c, const rpc::Incoming &) -> std::optional<rpc::Events> {
		t2.total(c, 8);  // not in the call table yet: throws
		return rpc::Events{};
	});
	t2.handle(throwing, [](RpcCall, const rpc::Incoming &) -> std::optional<rpc::Events> {
		rpc::Events e;
		e.body = [](std::string_view, bool) { throw std::runtime_error("consumer broke"); };
		return e;
	});
	const auto g = groups_on(2, two.transport->loop_of_node(1), 1)[0];
	one.stores({g});
	two.stores({g});
	std::atomic<std::uint64_t> delivered{0};
	two.transport->on_deliver(two.transport->loop_of_group(g), [&](const Received &) {
		++delivered;
		return true;
	});
	one.start();
	two.start();
	const auto at = one.transport->loop_of_group(g);
	auto group_frame = [&] { one.post(at, [&] { one.transport->send(at, LinkLane::Bulk, FrameKind::data, {g, 1, 2}, 2, std::string(1024, 'g')); }); };
	group_frame();
	auto warm = start_call(one, 2, echo, 64 << 10, 10s);
	const bool warmed = until([&] { return warm->done.load() && delivered == 1; }, 10s) && warm->status.outcome == rpc::Outcome::ok;
	const auto links = one.total(&HostTransportStats::links) + two.total(&HostTransportStats::links);
	auto a = start_call(one, 2, early, 64, 10s);
	auto b = start_call(one, 2, throwing, 1 << 20, 10s);
	const bool ended = until([&] { return a->done && b->done; }, 10s);
	group_frame();
	auto c = start_call(one, 2, echo, 1 << 20, 10s);
	const bool next = until([&] { return c->done.load() && delivered == 2; }, 10s);
	std::this_thread::sleep_for(100ms);
	const auto failed = std::uint32_t(rpc::Code::handler_failed);
	const auto links_after = one.total(&HostTransportStats::links) + two.total(&HostTransportStats::links);
	const auto malformed = one.total(&HostTransportStats::malformed) + two.total(&HostTransportStats::malformed);
	const bool freed = until([&] { return pools_empty(one) && pools_empty(two); }, 2s);
	const bool ok = warmed && ended && next && a->ends == 1 && a->status.outcome == rpc::Outcome::error && a->status.code == failed &&
					b->ends == 1 && b->status.outcome == rpc::Outcome::error && b->status.code == failed && b->status.text == "consumer broke" &&
					c->status.outcome == rpc::Outcome::ok && c->received == 1 << 20 && !c->mismatched && links_after == links &&
					!malformed && one.ended(rpc::Outcome::connection_aborted) == 0 && freed;
	std::printf("local-throw: the early handler's call ended %d code %u; the throwing consumer's %d code %u '%s'; the next echo %d with %llu of %u bytes, %llu mismatched; group frames delivered %llu of 2; links %llu then %llu, malformed %llu; pools freed: %s %s\n",
				int(a->status.outcome), a->status.code, int(b->status.outcome), b->status.code, b->status.text.c_str(), int(c->status.outcome),
				(unsigned long long)c->received.load(), 1u << 20, (unsigned long long)c->mismatched.load(), (unsigned long long)delivered.load(),
				(unsigned long long)links, (unsigned long long)links_after, (unsigned long long)malformed, freed ? "yes" : "no", ok ? "ok" : "FAILED");
	one.stop();
	two.stop();
	return ok;
}
// A send the kernel holds (macOS's sosend sleeps in its M_WAIT cluster allocation, 3.5 s on CI):
// once armed, the first TLS record of 16 KB or more that a host writes sleeps `ms` inside
// SSL_write, on the thread of the loop that writes it. Set on that host's context alone.
struct SendStall {
	static inline std::atomic<bool> armed{false}, fired{false};
	static inline std::atomic<std::uint64_t> ms{0};
	static inline std::atomic<std::thread::id> thread{};
	static void on(int write_p, int, int content_type, const void *buf, std::size_t len, SSL *, void *) {
		if (!write_p || content_type != SSL3_RT_HEADER || len < 5 || !armed)
			return;
		const auto *header = static_cast<const unsigned char *>(buf);
		if ((std::size_t(header[3]) << 8 | header[4]) < 16384 || fired.exchange(true))
			return;
		thread = std::this_thread::get_id();
		std::this_thread::sleep_for(std::chrono::milliseconds(ms.load()));
	}
	// The loop of `host` whose thread the stall held, or -1.
	static int loop_of(const Host &host) {
		for (std::size_t k = 0; k != host.loops.size(); ++k)
			if (host.loops[k]->thread.get_id() == thread.load())
				return int(k);
		return -1;
	}
};

// A3 (R2, Xapiand:a3b4b4903): four calls to host 2 hold 16 MiB of its credit when host 2 stops
// reading for 4 s; host 1's 2 MiB rpc_outgoing_bytes holds at most host 2's connection queue, so a
// 1 MiB echo to host 3 completes while host 2 is still stopped. Once host 2 resumes, host 1's next
// 16 KB record is held 6 s in SSL_write (SendStall, past CI's 5.2 s kernel hold and the default
// 5 s dead_after); the hosts' 15 s dead_after outlasts both, so the stopped calls end ok.
bool stalled_peer() {
	constexpr std::uint32_t L = 2;
	constexpr auto stall = 4000ms, send_hold = 6000ms;
	Host one(1, L), two(2, L), three(3, L);
	Server s2, s3;
	HostTransportOptions peer;
	peer.links.connection.dead_after = 15s;
	HostTransportOptions options = peer;
	options.rpc.outgoing_bytes = 2 << 20;
	SendStall::armed = SendStall::fired = false;
	SendStall::ms = std::uint64_t(send_hold.count());
	one.open(addresses({&two, &three}), options, [](asio::ssl::context &tls) { SSL_CTX_set_msg_callback(tls.native_handle(), &SendStall::on); });
	two.open(addresses({&one}), peer);
	three.open(addresses({&one}), peer);
	s2.install(*two.transport);
	s3.install(*three.transport);
	one.start();
	two.start();
	three.start();
	auto w2 = start_call(one, 2, echo, 64, 10s), w3 = start_call(one, 3, echo, 64, 10s);
	if (!until([&] { return w2->done && w3->done; }, 10s))
		return false;
	std::vector<std::shared_ptr<Seen>> held;
	for (int i = 0; i != 4; ++i)
		held.push_back(start_call(one, 2, sink, 4 << 20, 30s, 1024));  // the writer waits after the Call
	const bool credited = until([&] {
		return one.at(2, [&] {
			for (auto &c : held)
				if (one.transport->sendable(c->out.call) == 0)
					return false;
			return true;
		});
	}, 10s);
	const auto stalled = steady::now();
	std::atomic<std::int64_t> slept{-1}, woke{-1};  // host 2's stall, in ms after `stalled`
	const auto since = [&stalled] { return std::chrono::duration_cast<std::chrono::milliseconds>(steady::now() - stalled).count(); };
	two.post(two.transport->bulk_loop_of_node(1), [&] {
		slept = since();
		std::this_thread::sleep_for(stall);
		woke = since();
		SendStall::armed = true;
	});
	std::this_thread::sleep_for(100ms);
	one.at(2, [&] {
		for (auto &c : held) {
			c->out.limit = ~std::uint64_t{0};
			c->out.pump();
		}
		return 0;
	});
	std::this_thread::sleep_for(500ms);  // host 2's socket and host 1's queue to it fill
	const auto outgoing = one.transport->outgoing_pool().used();
	auto live = start_call(one, 3, echo, 1 << 20, 30s);
	const bool done = until([&] { return live->done.load(); }, 10s);
	const auto took = live->done ? std::uint64_t(std::chrono::duration_cast<std::chrono::milliseconds>(live->finished - live->started).count()) : 0;
	const bool before = live->done && live->finished < stalled + stall;
	const bool all = until([&] {
		for (auto &c : held)
			if (!c->done)
				return false;
		return true;
	}, 20s);
	bool ok_all = all;
	for (auto &c : held)
		ok_all &= c->status.outcome == rpc::Outcome::ok && !c->out.failed;
	const bool freed = until([&] { return pools_empty(one) && pools_empty(two) && pools_empty(three); }, 5s);
	const int held_loop = SendStall::loop_of(one);
	const bool send_held = SendStall::fired && held_loop == int(one.transport->bulk_loop_of_node(2));
	SendStall::armed = false;
	const bool ok = credited && done && before && live->status.outcome == rpc::Outcome::ok && live->received == 1 << 20 &&
					!live->mismatched && send_held && ok_all && freed;
	std::printf("stalled-peer: host 2 stopped with 16 MiB credited; host 1's rpc_outgoing_bytes held %zu of %zu; the echo to host 3 took %llu ms, %s host 2 resumed; host 1's send to it then held %llu ms %s (its loop %d, node 2's bulk loop %u); the stopped calls %s; pools freed: %s %s\n",
				outgoing, std::size_t(2) << 20, (unsigned long long)took, before ? "before" : "after", (unsigned long long)send_hold.count(),
				SendStall::fired ? "yes" : "NEVER", held_loop, one.transport->bulk_loop_of_node(2), ok_all ? "all ok" : "NOT ok",
				freed ? "yes" : "no", ok ? "ok" : "FAILED");
	if (!ok) {
		std::printf("stalled-peer: host 2's bulk loop slept at %lld ms and woke at %lld ms after the stall was posted\n",
					(long long)slept.load(), (long long)woke.load());
		for (std::size_t i = 0; i != held.size(); ++i) {
			const auto &c = held[i];
			std::printf("stalled-peer: held call %zu: %s, outcome %d code %u '%s', ended %lld ms after the stall; sent %llu of %llu; write failed %d\n",
						i, c->done ? "done" : "OPEN", int(c->status.outcome), c->status.code, c->status.text.c_str(),
						c->done ? (long long)std::chrono::duration_cast<std::chrono::milliseconds>(c->finished - stalled).count() : -1LL,
						(unsigned long long)c->out.sent, (unsigned long long)c->out.total, int(c->out.failed.load()));
		}
		for (auto *h : {&one, &two})
			std::printf("stalled-peer: host %d: links %llu, dead %llu, stuck %llu, failed %llu\n", h == &one ? 1 : 2,
						(unsigned long long)h->total(&HostTransportStats::links), (unsigned long long)h->total(&HostTransportStats::dead),
						(unsigned long long)h->total(&HostTransportStats::stuck), (unsigned long long)h->total(&HostTransportStats::failed));
	}
	one.stop();
	two.stop();
	three.stop();
	return ok;
}
// F18: the child's host 2 stops the whole process in its reader, so host 1's fetch passes its
// deadline with the Call read and no reply sent. After SIGCONT the reply goes out to a retired id:
// host 1 drops it (rule 9) and keeps the connection, and the next fetch runs on that connection.
const char *self = nullptr;
constexpr std::size_t late_bytes = 64 * 1024;
int serve_stopped(std::uint16_t parent) {
	Host two(2, 1);
	HostTransportOptions options;
	options.rpc.reader = bytes_reader([](std::string_view name) -> std::optional<std::string> {
		if (name == "frozen")
			::raise(SIGSTOP);  // the placed stop: the reply leaves only after SIGCONT
		if (name == "gone")
			::raise(SIGKILL);  // gone at once: TSan's _exit sleeps atexit_sleep_ms (1 s) with the sockets open
		return bytes_at(0, late_bytes);
	});
	two.open({{1, {"127.0.0.1", parent}}}, options);
	two.start();
	std::printf("%u\n", unsigned(two.port()));
	std::fflush(stdout);
	char c;
	while (::read(STDIN_FILENO, &c, 1) > 0) {  // until host 1 closes the pipe
	}
	two.stop();
	return 0;
}
// Host 2 as serve_stopped in a child process dialing `one`: its pid, its port (0 when it did not
// start) and the pipe whose close ends it.
struct Child {
	pid_t pid = 0;
	std::uint16_t port = 0;
	int pipe = -1;
};
Child spawn_child(Host &one, const char *test) {
	Child child;
	int to_child[2], from_child[2];
	if (::pipe(to_child) || ::pipe(from_child))
		return child;
	posix_spawn_file_actions_t actions;
	posix_spawn_file_actions_init(&actions);
	posix_spawn_file_actions_adddup2(&actions, to_child[0], STDIN_FILENO);
	posix_spawn_file_actions_adddup2(&actions, from_child[1], STDOUT_FILENO);
	posix_spawn_file_actions_addclose(&actions, to_child[1]);
	posix_spawn_file_actions_addclose(&actions, from_child[0]);
	const std::string port = std::to_string(one.port());
	char *args[] = {const_cast<char *>(self), const_cast<char *>(fixture.c_str()), const_cast<char *>("serve-stopped"),
					const_cast<char *>(port.c_str()), nullptr};
	const int spawned = ::posix_spawn(&child.pid, self, &actions, nullptr, args, environ);
	posix_spawn_file_actions_destroy(&actions);
	::close(to_child[0]);
	::close(from_child[1]);
	child.pipe = to_child[1];
	if (spawned) {
		std::printf("%s: posix_spawn %s: %s FAILED\n", test, self, std::strerror(spawned));
		::close(from_child[0]);
		return child;
	}
	std::string line;
	for (char c; line.find('\n') == std::string::npos && ::read(from_child[0], &c, 1) == 1;)
		line += c;
	::close(from_child[0]);
	child.port = std::uint16_t(std::strtoul(line.c_str(), nullptr, 10));
	return child;
}
bool stop_drain() {
	Host one(1, 1);
	const auto spawned = spawn_child(one, "stop-drain");
	if (!spawned.pid)
		return false;
	const auto child = spawned.pid;
	const auto child_port = spawned.port;
	HostTransportOptions options;
	options.rpc.fetch_deadline = 1s;
	one.open({{2, {"127.0.0.1", child_port}}}, options);
	one.start();
	struct Got {
		std::atomic<bool> done{false};
		std::error_code error;
		std::optional<std::string> bytes;
	};
	auto fetch = [&](const char *name) {
		auto got = std::make_shared<Got>();
		one.at(2, [&] {
			one.transport->fetch(2, name, [got](std::error_code e, std::optional<std::string> b) {
				got->error = e;
				got->bytes = std::move(b);
				got->done = true;
			});
			return 0;
		});
		until([&] { return got->done.load(); }, 10s);
		return got;
	};
	auto exact = [](const Got &g) { return g.done && !g.error && g.bytes && *g.bytes == bytes_at(0, late_bytes); };
	const bool first = child_port && exact(*fetch("small"));
	const auto links = one.total(&HostTransportStats::links);
	const auto frozen = fetch("frozen");
	int status = 0;
	bool stopped = false;
	until([&] { return stopped = ::waitpid(child, &status, WUNTRACED | WNOHANG) == child && WIFSTOPPED(status); }, 5s);
	const auto before = one.lane(&LaneStats::bytes_in);
	::kill(child, SIGCONT);
	const bool late = until([&] { return one.lane(&LaneStats::bytes_in) >= before + late_bytes; }, 10s);
	const auto again = fetch("small");
	const bool kept = one.total(&HostTransportStats::links) == links && one.ended(rpc::Outcome::connection_aborted) == 0;
	const bool ok = first && stopped && frozen->error == std::errc::timed_out && late && exact(*again) && kept;
	std::printf("stop-drain: first fetch %s; the child stopped in its reader %s, the fetch ended %s; after SIGCONT %llu late "
				"bytes arrived %s; the next fetch %s on the same connection %s (links %llu then %llu) %s\n",
				first ? "ok" : "FAILED", stopped ? "yes" : "NO", frozen->error.message().c_str(),
				(unsigned long long)(one.lane(&LaneStats::bytes_in) - before), late ? "yes" : "NO", exact(*again) ? "ok" : "FAILED",
				kept ? "yes" : "NO", (unsigned long long)links, (unsigned long long)one.total(&HostTransportStats::links),
				ok ? "ok" : "FAILED");
	one.stop();
	::kill(child, SIGCONT);
	::close(spawned.pipe);
	if (!until([&] { return ::waitpid(child, &status, WNOHANG) == child; }, 10s)) {
		::kill(child, SIGKILL);
		::waitpid(child, &status, 0);
	}
	return ok;
}
} // namespace

// T3: a lane-only Bulk connection held past lane_idle, then released and drained.
bool hold() {
	Host one(1, 2), two(2, 2);
	HostTransportOptions options;
	options.rpc.idle = 300ms;
	one.open(addresses({&two}), options);
	two.open(addresses({&one}));
	one.start();
	two.start();
	const auto k = one.transport->bulk_loop_of_node(2);
	auto linked = [&] { return one.at(2, [&] { return one.transport->linked(k, 2, LinkLane::Bulk); }); };
	one.at(2, [&] { return one.transport->hold(2), 0; });
	const bool up = until(linked, 10s);
	std::this_thread::sleep_for(1s);
	const bool kept = linked() && !one.lane(&LaneStats::drains);
	one.at(2, [&] { return one.transport->release(2), 0; });
	const auto released = steady::now();
	const bool closed = until([&] { return !linked(); }, 5s);
	const auto after = ms_since(released);
	const bool ok = up && kept && closed && one.lane(&LaneStats::drains) == 1 && one.lane(&LaneStats::retired) >= 1 &&
					one.total(&HostTransportStats::links) == 1;
	std::printf("hold: Bulk up %s, kept 1 s past a 300 ms lane_idle %s; released, it closed after %llu ms (drains %llu, retired %llu) %s\n",
				up ? "yes" : "NO", kept ? "yes" : "NO", (unsigned long long)after, (unsigned long long)one.lane(&LaneStats::drains),
				(unsigned long long)one.lane(&LaneStats::retired), ok ? "ok" : "FAILED");
	one.stop();
	two.stop();
	return ok;
}

// D7, T8: host 1's lane_idle (300 ms) drains the connection while host 2's loop is held 600 ms;
// in that turn host 2 starts 5 calls on it. Host 1 sent Drain before closing, so each ends
// not_processed (or ok), never connection_aborted, and host 2's next call dials again.
bool idle_race() {
	Host one(1, 2), two(2, 2);
	Server server;
	HostTransportOptions options;
	options.rpc.idle = 300ms;
	one.open(addresses({&two}), options);
	two.open(addresses({&one}));
	server.install(*one.transport);
	one.start();
	two.start();
	auto first = start_call(two, 1, echo, 64, 10s);
	const bool done = until([&] { return first->done.load(); }, 10s);
	std::vector<std::shared_ptr<Seen>> racing;
	two.at(1, [&] {
		std::this_thread::sleep_for(600ms);  // host 1 drains and closes meanwhile, unread here
		for (int i = 0; i != 5; ++i) {
			auto seen = std::make_shared<Seen>();
			seen->out.transport = two.transport.get();
			seen->out.call = two.transport->call(1, echo, {.deadline = rpc::Clock::now() + 10s}, bytes_at(0, 64), checking(*two.transport, seen));
			racing.push_back(seen);
		}
		return 0;
	});
	const bool ended = until([&] { return std::all_of(racing.begin(), racing.end(), [](auto &s) { return s->done.load(); }); }, 10s);
	int ok_n = 0, not_processed = 0, aborted = 0;
	for (auto &r : racing) {
		ok_n += r->status.outcome == rpc::Outcome::ok;
		not_processed += r->status.outcome == rpc::Outcome::not_processed;
		aborted += r->status.outcome == rpc::Outcome::connection_aborted;
	}
	auto next = start_call(two, 1, echo, 64, 10s);
	const bool again = until([&] { return next->done.load(); }, 10s) && next->status.outcome == rpc::Outcome::ok;
	const bool ok = done && first->status.outcome == rpc::Outcome::ok && ended && ok_n + not_processed == 5 && !aborted &&
					one.lane(&LaneStats::drains) >= 1 && again;
	std::printf("idle-race: host 1 drained %llu time(s); of 5 calls racing the close %d ok, %d not_processed, %d connection_aborted; the next call %s %s\n",
				(unsigned long long)one.lane(&LaneStats::drains), ok_n, not_processed, aborted, again ? "completed" : "FAILED", ok ? "ok" : "FAILED");
	one.stop();
	two.stop();
	return ok;
}

// D8 (review C1): a call to a peer after its drain() ends not_processed within a round trip or
// two: the peer drains each link it accepts at once, and its second empty Drain ends the call.
bool peer_shutdown() {
	Host one(1, 2), two(2, 2);
	Server s1, s2;
	one.open(addresses({&two}));
	two.open(addresses({&one}));
	s1.install(*one.transport);
	s2.install(*two.transport);
	one.start();
	two.start();
	auto warm = start_call(two, 1, echo, 64, 10s);
	const bool warmed = until([&] { return warm->done.load(); }, 10s) && warm->status.outcome == rpc::Outcome::ok;
	one.transport->drain();
	std::this_thread::sleep_for(300ms);
	const auto links0 = two.total(&HostTransportStats::links);
	auto late = start_call(two, 1, echo, 64, 3s);
	const bool ended = until([&] { return late->done.load(); }, 5s);
	const auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(late->finished - late->started).count();
	const auto links = two.total(&HostTransportStats::links) - links0;
	const bool ok = warmed && ended && late->status.outcome == rpc::Outcome::not_processed && ms < 1000 && links <= 2 &&
					two.lane(&LaneStats::requeued) <= 1 && !two.ended(rpc::Outcome::timed_out);
	std::printf("peer-shutdown: a call after host 1's drain() ended %s outcome %d after %lld ms; host 2 made %llu links, requeued %llu; "
				"host 1 drains %llu %s\n",
				ended ? "with" : "NEVER", int(late->status.outcome), (long long)ms, (unsigned long long)links,
				(unsigned long long)two.lane(&LaneStats::requeued), (unsigned long long)one.lane(&LaneStats::drains), ok ? "ok" : "FAILED");
	one.stop();
	two.stop();
	return ok;
}

// T8: a graceful shutdown drains the lane; the call in flight completes.
bool shutdown() {
	Host one(1, 2), two(2, 2);
	Server server;
	HostTransportOptions client;
	client.rpc.drain_deadline = 15s;  // past the echo's time under TSan load; the 5 s default is not
	one.open(addresses({&two}), client);
	two.open(addresses({&one}));
	server.install(*two.transport);
	one.start();
	two.start();
	auto big = start_call(one, 2, echo, 4 << 20, 20s);
	const bool streaming = until([&] { return big->received > 0; }, 10s);
	one.transport->drain();
	const bool done = until([&] { return big->done.load(); }, 20s);
	auto late = start_call(one, 2, echo, 64, 10s);
	const bool refused = until([&] { return late->done.load(); }, 5s) && late->status.outcome == rpc::Outcome::not_processed;
	const auto k = one.transport->bulk_loop_of_node(2);
	const bool closed = until([&] { return one.at(2, [&] { return one.transport->lanes_drained(k); }); }, 10s);
	const bool ok = streaming && done && big->status.outcome == rpc::Outcome::ok && big->received == 4 << 20 && !big->mismatched && refused &&
					closed && one.lane(&LaneStats::drains) == 1 && one.lane(&LaneStats::retired) >= 1 &&
					!one.ended(rpc::Outcome::connection_aborted) && !two.ended(rpc::Outcome::connection_aborted);
	std::printf("shutdown: the 4 MiB echo in flight ended %d with %llu bytes; a call after drain() ended %d; the lanes closed %s; aborted %llu %s\n",
				int(big->status.outcome), (unsigned long long)big->received, int(late->status.outcome), closed ? "yes" : "NO",
				(unsigned long long)(one.ended(rpc::Outcome::connection_aborted) + two.ended(rpc::Outcome::connection_aborted)), ok ? "ok" : "FAILED");
	one.stop();
	two.stop();
	return ok;
}

// The longest each loop went without turning, in ms: a probe posted every 5 ms, timed to its run.
class Turns {
	struct Probe {
		std::atomic<std::int64_t> posted{-1};  // ms since `began`, -1 when none waits
		std::atomic<std::uint64_t> worst{0};
	};
	std::vector<std::pair<Host *, std::uint32_t>> loops_;
	std::shared_ptr<std::vector<Probe>> probes_;
	steady::time_point began_ = steady::now();
	std::atomic<bool> done_{false};
	std::thread thread_;

public:
	explicit Turns(std::vector<std::pair<Host *, std::uint32_t>> loops)
		: loops_(std::move(loops)), probes_(std::make_shared<std::vector<Probe>>(loops_.size())) {
		thread_ = std::thread([this] {
			while (!done_) {
				for (std::size_t i = 0; i != loops_.size(); ++i) {
					auto &p = (*probes_)[i];
					const auto now = std::int64_t(ms_since(began_));
					if (const auto at = p.posted.load(); at >= 0) {
						p.worst = std::max<std::uint64_t>(p.worst, std::uint64_t(now - at));
						continue;
					}
					p.posted = now;
					loops_[i].first->post(loops_[i].second, [probes = probes_, began = began_, i] {
						auto &q = (*probes)[i];
						q.worst = std::max<std::uint64_t>(q.worst, ms_since(began) - std::uint64_t(q.posted.load()));
						q.posted = -1;
					});
				}
				std::this_thread::sleep_for(5ms);
			}
		});
	}
	std::uint64_t worst(std::size_t i) const { return (*probes_)[i].worst; }
	void stop() {
		if (!done_.exchange(true))
			thread_.join();
	}
	~Turns() { stop(); }
};

// D8, A4: fetch beside a maximal upload on one Bulk connection, against heartbeats. With `stall`,
// host 2's first 16 KB record written after the fetch is asked sleeps that long in SSL_write
// (SendStall), and heartbeats keep the same bound: that send holds Bulk's loop, not Control's.
// RPC_HOST_FETCH_SLOW_READ=ms makes building the 16 MiB reply that much slower.
bool fetch(std::chrono::milliseconds stall = {}) {
#ifndef SO_NOSIGPIPE
	// A write() to a peer that closed raises SIGPIPE here: the host ignores it (main).
	std::raise(SIGPIPE);
#endif
	constexpr std::uint32_t L = 2;
	const std::string expected = bytes_at(0, 16 << 20);
	const auto *slow_read = std::getenv("RPC_HOST_FETCH_SLOW_READ");
	const auto slow_ms = std::chrono::milliseconds(slow_read ? std::strtoull(slow_read, nullptr, 10) : 0);
	std::atomic<std::uint64_t> built_ms{0}, on_loop{0};
	auto build = [&expected, &built_ms, slow_ms](std::string_view name) -> std::optional<std::string> {
		if (name == "throws")
			throw std::runtime_error("the disk broke");
		if (name == "big") {
			const auto t = steady::now();
			std::this_thread::sleep_for(slow_ms);
			std::string bytes = expected;
			built_ms = std::max<std::uint64_t>(built_ms, ms_since(t));
			return bytes;
		}
		if (name == "huge")
			return std::string(48 << 20, 'h');
		if (name == "slow")
			return expected.substr(0, 4 << 20);
		return std::nullopt;
	};
	// The replies are built before the loops start and the reader moves one out, so no
	// connection's loop builds 16 MiB: a host serves from memory (docs/mechanisms/peer-fetch.md).
	// A name asked past them builds on the loop, counted.
	std::mutex mutex;
	std::map<std::string, std::vector<std::string>, std::less<>> ready;
	for (auto [name, n] : {std::pair{"big", 2}, {"huge", 1}, {"slow", 5}})
		for (int i = 0; i != n; ++i)
			ready[name].push_back(*build(name));
	Host one(1, L), two(2, L);
	HostTransportOptions client, server;
	client.rpc.fetch_bytes = 32 << 20;
	server.rpc.reader = bytes_reader([&mutex, &ready, &build, &on_loop](std::string_view name) -> std::optional<std::string> {
		{
			std::lock_guard hold(mutex);
			if (auto it = ready.find(name); it != ready.end() && !it->second.empty()) {
				auto bytes = std::move(it->second.back());
				it->second.pop_back();
				return bytes;
			}
		}
		auto bytes = build(name);
		on_loop += bytes.has_value();
		return bytes;
	});
	one.open(addresses({&two}), client);
	SendStall::ms = std::uint64_t(stall.count());
	two.open(addresses({&one}), server, [stall](asio::ssl::context &tls) {
		if (stall.count())
			SSL_CTX_set_msg_callback(tls.native_handle(), &SendStall::on);
	});
	const auto reader = one.transport->loop_of_node(2);
	const auto beat = groups_on(L, reader, 1)[0];
	const auto uploads = groups_on(L, 1 - reader, 4);
	for (auto *h : {&one, &two}) {
		h->stores({beat});
		h->stores(uploads);
	}
	Beats beats;
	std::atomic<std::uint64_t> uploaded{0};
	for (std::uint32_t k = 0; k != L; ++k)
		one.transport->on_deliver(k, [&](const Received &r) {
			if (r.route.group == beat)
				beats.beat();
			else
				uploaded += r.payload.size();
			return true;
		});
	one.start();
	two.start();
	const auto hb = two.transport->loop_of_group(beat), up = two.transport->loop_of_group(uploads[0]);
	auto heartbeat = [&] { two.post(hb, [&] { two.transport->send(hb, LinkLane::Control, FrameKind::control, {beat, 2, 1}, 1, "beat"); }); };
	// A burst is 4 groups x 8 frames of 1 MiB, one frame per turn of the loop: a heartbeat posted
	// meanwhile waits for one frame, not the burst.
	std::function<void(std::size_t)> upload_frame = [&](std::size_t i) {
		two.transport->send(up, LinkLane::Bulk, FrameKind::data, {uploads[i / 8], 2, 1}, 1, std::string(1 << 20, 'u'));
		if (i + 1 != uploads.size() * 8)
			two.post(up, [&upload_frame, i] { upload_frame(i + 1); });
	};
	auto upload = [&] { two.post(up, [&] { upload_frame(0); }); };
	if (!until([&] { heartbeat(); return beats.count > 0; }, 10s))
		return false;
	beats.worst = 0;
	Lag lag;
	// The loops of each host's link to the other: Bulk's (the fetch's), then Control's (the heartbeats').
	Turns turns({{&one, one.transport->bulk_loop_of_node(2)}, {&two, two.transport->bulk_loop_of_node(1)}, {&one, reader},
				 {&two, two.transport->loop_of_node(1)}});
	struct Got {
		std::atomic<bool> done{false};
		std::error_code error;
		std::optional<std::string> bytes;
	};
	auto fetch = [&](const char *name) {
		auto got = std::make_shared<Got>();
		one.at(2, [&] {
			one.transport->fetch(2, name, [got](std::error_code e, std::optional<std::string> b) {
				got->error = e;
				got->bytes = std::move(b);
				got->done = true;
			});
			return 0;
		});
		return got;
	};
	// Uploads start 200 ms before the fetch, heartbeats throughout. With a stall the uploads stop
	// at 256 MiB, as a group's window bounds them: the uploader shares host 2's Control loop and,
	// no longer held by the stall, would otherwise queue a burst every 200 ms for the whole fetch.
	const auto start = steady::now();
	std::shared_ptr<Got> big;
	std::uint64_t before = 0;
	steady::time_point began = start;
	for (std::int64_t tick = 0; !(big && big->done) && ms_since(start) < 30'000; ++tick) {
		if (tick == 2) {
			before = uploaded.load();
			began = steady::now();
			SendStall::armed = true;
			big = fetch("big");
		}
		heartbeat();
		if (tick % 2 == 0 && (!stall.count() || tick < 16))
			upload();
		std::this_thread::sleep_until(start + (tick + 1) * 100ms);
	}
	const auto fetched_ms = ms_since(began);
	const std::uint64_t turned[] = {turns.worst(0), turns.worst(1), turns.worst(2), turns.worst(3)};
	const auto beside = uploaded.load() - before;
	const bool exact = big && big->done && !big->error && big->bytes && *big->bytes == expected;
	auto missing = fetch("none"), throws = fetch("throws"), huge = fetch("huge");
	std::vector<std::shared_ptr<Got>> slow;
	for (int i = 0; i != 5; ++i)
		slow.push_back(fetch("slow"));
	const bool ended = until([&] {
		bool all = missing->done && throws->done && huge->done;
		for (auto &g : slow)
			all &= g->done.load();
		return all;
	}, 30s);
	int busy = 0, slow_ok = 0;
	const auto first_4 = expected.substr(0, 4 << 20);
	for (auto &g : slow) {
		busy += g->error == std::errc::resource_unavailable_try_again;
		slow_ok += !g->error && g->bytes && *g->bytes == first_4;
	}
	// The same name again: the reader must not serve a reply it already moved out.
	auto again = fetch("big");
	const bool again_exact = until([&] { return again->done.load(); }, 30s) && !again->error && again->bytes && *again->bytes == expected;
	const bool table = ended && !missing->error && !missing->bytes && throws->error == std::errc::io_error &&
					   huge->error == std::errc::message_size && busy >= 1 && busy + slow_ok == 5 && again_exact;
	const auto lagged = lag.stop();
	turns.stop();
	const auto bound = 1000 + lagged;
	const bool stalled = !stall.count() || SendStall::fired;
	const bool ok = exact && beside > 0 && beats.worst < bound && table && stalled;
	if (stall.count())
		std::printf("fetch: one 16 KB record held %llu ms in SSL_write %s, on host 2's loop %d (bulk loops from %u)\n",
					(unsigned long long)stall.count(), SendStall::fired ? "yes" : "NEVER", SendStall::loop_of(two),
					two.transport->loops());
	std::printf("fetch: the 16 MiB reply took %llu ms to build, %llu replies built by the reader on its loop; the longest turn until it "
				"arrived of the Bulk links' loops: host 1's %llu ms, host 2's %llu ms; of the Control links' loops: %llu ms, %llu ms "
				"(in the whole case: %llu, %llu; %llu, %llu)\n",
				(unsigned long long)built_ms.load(), (unsigned long long)on_loop.load(), (unsigned long long)turned[0],
				(unsigned long long)turned[1], (unsigned long long)turned[2], (unsigned long long)turned[3],
				(unsigned long long)turns.worst(0), (unsigned long long)turns.worst(1), (unsigned long long)turns.worst(2),
				(unsigned long long)turns.worst(3));
	const auto big_error = !big || !big->done ? std::string("not done") : big->error ? big->error.message() : std::string("ok");
	std::printf("fetch: 16 MiB arrived exact %s (%s) in %llu ms beside %llu MiB of group uploads on Bulk; links %llu+%llu, "
				"ended dead %llu, stuck %llu, failed %llu; dropped %llu, overrun %llu; heartbeats' longest gap %llu ms of %llu allowed (1000 plus the host's %llu ms of lag); missing %s, "
				"a throwing reader %s, 48 MiB over 32 MiB %s, five 4 MiB at once: %d ok, %d refused; the 16 MiB again exact %s %s\n",
				exact ? "yes" : "NO", big_error.c_str(), (unsigned long long)fetched_ms, (unsigned long long)(beside >> 20),
				(unsigned long long)one.total(&HostTransportStats::links), (unsigned long long)two.total(&HostTransportStats::links),
				(unsigned long long)(one.total(&HostTransportStats::dead) + two.total(&HostTransportStats::dead)),
				(unsigned long long)(one.total(&HostTransportStats::stuck) + two.total(&HostTransportStats::stuck)),
				(unsigned long long)(one.total(&HostTransportStats::failed) + two.total(&HostTransportStats::failed)),
				(unsigned long long)(one.total(&HostTransportStats::dropped) + two.total(&HostTransportStats::dropped)),
				(unsigned long long)(one.total(&HostTransportStats::overrun) + two.total(&HostTransportStats::overrun)),
				(unsigned long long)beats.worst, (unsigned long long)bound, (unsigned long long)lagged,
				!missing->error && !missing->bytes ? "nullopt" : "WRONG", throws->error.message().c_str(), huge->error.message().c_str(), slow_ok,
				busy, again_exact ? "yes" : "NO", ok ? "ok" : "FAILED");
	one.stop();
	two.stop();
	return ok;
}

// D8: host 2's reader holds node 1's connection loop 1.5 s past host 1's 1 s dead_after with
// three fetches on the connection, so host 1 ends both links dead (CI's shape, a kernel write
// held that loop 5.2 s): each fetch is asked again on the next connection and ends as it would
// have, the 4 MiB ones exact and the 48 MiB one message_size (control: the fetch not asked again).
bool fetch_dead() {
	constexpr std::uint32_t L = 2;
	const std::string expected = bytes_at(0, 4 << 20);
	Host one(1, L), two(2, L);
	HostTransportOptions client, server;
	client.rpc.fetch_bytes = 32 << 20;
	client.links.connection.dead_after = 1000ms;
	server.links.connection.keepalive = 100ms;  // host 1 hears it every 100 ms but while it is held
	std::atomic<int> held{0};
	server.rpc.reader = bytes_reader([&](std::string_view name) -> std::optional<std::string> {
		if (name == "held" && held++ == 0)
			std::this_thread::sleep_for(1500ms);
		if (name == "huge")
			return std::string(48 << 20, 'h');
		return expected;
	});
	one.open(addresses({&two}), client);
	two.open(addresses({&one}), server);
	one.start();
	two.start();
	struct Got {
		std::atomic<bool> done{false};
		std::error_code error;
		std::optional<std::string> bytes;
	};
	std::vector<std::shared_ptr<Got>> got;
	one.at(2, [&] {
		for (const char *name : {"held", "huge", "big"}) {
			auto g = got.emplace_back(std::make_shared<Got>());
			one.transport->fetch(2, name, [g](std::error_code e, std::optional<std::string> b) {
				g->error = e;
				g->bytes = std::move(b);
				g->done = true;
			});
		}
		return 0;
	});
	const bool ended = until([&] { return got[0]->done && got[1]->done && got[2]->done; }, 30s);
	const auto exact = [&](const Got &g) { return !g.error && g.bytes && *g.bytes == expected; };
	const auto dead = one.total(&HostTransportStats::dead);
	const auto again = one.lane(&LaneStats::fetches_asked_again);
	const bool ok = ended && dead >= 1 && again == 3 && exact(*got[0]) && got[1]->error == std::errc::message_size && exact(*got[2]);
	const auto said = [](const Got &g) { return !g.done ? std::string("not done") : g.error ? g.error.message() : std::string("bytes"); };
	std::printf("fetch-dead: host 2's connection loop held 1500 ms against host 1's 1000 ms dead_after: links ended dead %llu, "
				"links %llu+%llu, fetches asked again %llu; the held 4 MiB %s (%s), 48 MiB over 32 MiB %s, the other 4 MiB %s (%s) %s\n",
				(unsigned long long)dead, (unsigned long long)one.total(&HostTransportStats::links),
				(unsigned long long)two.total(&HostTransportStats::links), (unsigned long long)again, exact(*got[0]) ? "exact" : "NOT EXACT",
				said(*got[0]).c_str(), said(*got[1]).c_str(), exact(*got[2]) ? "exact" : "NOT EXACT", said(*got[2]).c_str(), ok ? "ok" : "FAILED");
	one.stop();
	two.stop();
	return ok;
}

// A fetch from host 1 to node 2 and what it ended with, `ms` after `from`.
struct Fetched {
	std::atomic<bool> done{false};
	std::error_code error;
	std::optional<std::string> bytes;
	steady::time_point at{};
	std::string said() const { return !done ? "not done" : error ? error.message() : bytes ? "bytes" : "nullopt"; }
	std::uint64_t ms(steady::time_point from) const {
		return done ? std::uint64_t(std::chrono::duration_cast<std::chrono::milliseconds>(at - from).count()) : 0;
	}
};
std::shared_ptr<Fetched> fetch_of(Host &one, const char *name) {
	auto f = std::make_shared<Fetched>();
	one.at(2, [&] {
		one.transport->fetch(2, name, [f](std::error_code e, std::optional<std::string> b) {
			f->error = e;
			f->bytes = std::move(b);
			f->at = steady::now();
			f->done = true;
		});
		return 0;
	});
	return f;
}

// A fetch waiting for `calling` credit when its connection ends is placed again: host 1's 1 MiB
// calling pool goes to a first fetch, whose read holds host 2's bulk loop 1.5 s past host 1's
// 1 s dead_after, so the second's Call never left when the link ends dead (groups_test
// fetch-alongside's shape on CI run 48049955908). The first is asked again, the second handed
// back and placed again (rpc-lane.md, D7); both arrive exact, the second read once (control:
// closed-requeued, which ends it not_processed: resource_unavailable_try_again).
bool fetch_waiting() {
	const std::string expected = bytes_at(0, 4 << 20);
	Host one(1, 2), two(2, 2);
	HostTransportOptions client, server;
	client.rpc.calling_bytes = 1 << 20;
	client.links.connection.dead_after = 1000ms;
	server.links.connection.keepalive = 100ms;
	std::atomic<int> held{0}, waiting{0};
	server.rpc.reader = bytes_reader([&](std::string_view name) -> std::optional<std::string> {
		if (name == "held" && held++ == 0)
			std::this_thread::sleep_for(1500ms);
		if (name == "waiting")
			++waiting;
		return expected;
	});
	one.open(addresses({&two}), client);
	two.open(addresses({&one}), server);
	one.start();
	two.start();
	auto first = fetch_of(one, "held");
	auto second = fetch_of(one, "waiting");
	const bool ended = until([&] { return first->done && second->done; }, 30s);
	const auto exact = [&](const Fetched &f) { return !f.error && f.bytes && *f.bytes == expected; };
	const auto dead = one.total(&HostTransportStats::dead);
	const auto again = one.lane(&LaneStats::fetches_asked_again), requeued = one.lane(&LaneStats::requeued);
	const bool ok = ended && dead >= 1 && again == 1 && requeued == 1 && held == 2 && waiting == 1 && exact(*first) && exact(*second);
	std::printf("fetch-waiting: the link ended dead %llu times with the second fetch waiting for calling credit; asked again %llu (want 1), "
				"placed again %llu (want 1), read %d and %d times (want 2 and 1); the first %s (%s), the second %s (%s) %s\n",
				(unsigned long long)dead, (unsigned long long)again, (unsigned long long)requeued, held.load(), waiting.load(),
				exact(*first) ? "exact" : "NOT EXACT",
				first->said().c_str(), exact(*second) ? "exact" : "NOT EXACT", second->said().c_str(), ok ? "ok" : "FAILED");
	one.stop();
	two.stop();
	return ok;
}

// A fetch whose connection ends with 2 MiB of a 48 MiB reply in (host 2's reader then holds the
// connection's loop past host 1's dead_after) is asked again and arrives exact: the first
// attempt's bytes are dropped (control: the retry keeps them, no-clear).
bool fetch_partial() {
	const std::string expected = bytes_at(0, 48 << 20);
	Host one(1, 2), two(2, 2);
	HostTransportOptions client, server;
	client.rpc.fetch_bytes = 64 << 20;
	client.links.connection.dead_after = 1000ms;
	server.links.connection.keepalive = 100ms;
	std::atomic<int> held{0}, partials{0};
	server.rpc.reader = bytes_reader([&](std::string_view name) -> std::optional<std::string> {
		if (name == "held") {
			if (held++ == 0)
				std::this_thread::sleep_for(1500ms);
			return std::string("h");
		}
		++partials;
		return expected;
	});
	one.open(addresses({&two}), client);
	two.open(addresses({&one}), server);
	one.start();
	two.start();
	auto partial = fetch_of(one, "partial");
	until([&] { return one.lane(&LaneStats::bytes_in) >= (std::uint64_t(2) << 20) || partial->done; }, 10s);
	const auto in = one.lane(&LaneStats::bytes_in);
	auto h = fetch_of(one, "held");
	const bool ended = until([&] { return partial->done && h->done; }, 30s);
	const bool exact = !partial->error && partial->bytes && *partial->bytes == expected;
	const bool ok = ended && partials == 2 && exact && !h->error && h->bytes == "h";
	std::printf("fetch-partial: %llu KiB of 48 MiB in when the link was held; the reader ran %d times; it ended %s, %s (%zu bytes); held %s %s\n",
				(unsigned long long)(in >> 10), partials.load(), partial->said().c_str(), exact ? "exact" : "NOT EXACT",
				partial->bytes ? partial->bytes->size() : 0, h->said().c_str(), ok ? "ok" : "FAILED");
	one.stop();
	two.stop();
	return ok;
}

// Every connection dies under the fetch: it ends connection_aborted at the second end, asked
// twice and never a third time.
bool fetch_twice() {
	Host one(1, 2), two(2, 2);
	HostTransportOptions client, server;
	client.links.connection.dead_after = 1000ms;
	server.links.connection.keepalive = 100ms;
	std::atomic<int> calls{0};
	server.rpc.reader = bytes_reader([&](std::string_view) -> std::optional<std::string> {
		++calls;
		std::this_thread::sleep_for(1500ms);
		return std::string("x");
	});
	one.open(addresses({&two}), client);
	two.open(addresses({&one}), server);
	one.start();
	two.start();
	const auto start = steady::now();
	auto f = fetch_of(one, "held");
	until([&] { return f->done.load(); }, 20s);
	std::this_thread::sleep_for(1s);
	const auto again = one.lane(&LaneStats::fetches_asked_again);
	const bool ok = f->error == std::errc::connection_aborted && calls == 2 && again == 1;
	std::printf("fetch-twice: every connection held past dead_after: it ended %s after %llu ms, asked again %llu, the reader ran %d times %s\n",
				f->said().c_str(), (unsigned long long)f->ms(start), (unsigned long long)again, calls.load(), ok ? "ok" : "FAILED");
	one.stop();
	two.stop();
	return ok;
}

// The peer's process exits in its reader: the connection ends, the redial is refused, and the
// fetch ends connection_aborted at once, not at its 4 s fetch_deadline (control: ea48bc8).
bool fetch_gone() {
	Host one(1, 1);
	const auto child = spawn_child(one, "fetch-gone");
	if (!child.pid)
		return false;
	HostTransportOptions options;
	options.rpc.fetch_deadline = 4s;
	one.open({{2, {"127.0.0.1", child.port}}}, options);
	one.start();
	auto first = fetch_of(one, "small");
	until([&] { return first->done.load(); }, 10s);
	const auto start = steady::now();
	auto f = fetch_of(one, "gone");
	until([&] { return f->done.load(); }, 10s);
	const auto again = one.lane(&LaneStats::fetches_asked_again);
	const bool ok = child.port && first->bytes && f->error == std::errc::connection_aborted && f->ms(start) < 1000 && again == 1;
	std::printf("fetch-gone: first fetch %s; the peer's process exits in its reader: it ended %s after %llu ms of 4000, asked again %llu %s\n",
				first->said().c_str(), f->said().c_str(), (unsigned long long)f->ms(start), (unsigned long long)again, ok ? "ok" : "FAILED");
	one.stop();
	::close(child.pipe);
	int status = 0;
	if (!until([&] { return ::waitpid(child.pid, &status, WNOHANG) == child.pid; }, 10s)) {
		::kill(child.pid, SIGKILL);
		::waitpid(child.pid, &status, 0);
	}
	return ok;
}

// Host 1 reloads trusting only another CA: its link to node 2 aborts, the redial fails the TLS
// verification, and the fetch ends connection_aborted at once, not at its 4 s fetch_deadline
// (control: ea48bc8).
bool fetch_unverified() {
	Host one(1, 2), two(2, 2);
	HostTransportOptions client, server;
	client.rpc.fetch_deadline = 4s;
	server.rpc.reader = bytes_reader([&](std::string_view) -> std::optional<std::string> {
		std::this_thread::sleep_for(500ms);
		return std::string("x");
	});
	one.open(addresses({&two}), client);
	two.open(addresses({&one}), server);
	one.start();
	two.start();
	const auto start = steady::now();
	auto f = fetch_of(one, "held");
	std::this_thread::sleep_for(100ms);
	one.transport->reload(context(names[1], "rogue"));
	until([&] { return f->done.load(); }, 10s);
	std::uint64_t unverified = 0;
	for (std::uint32_t k = 0; k != one.loops.size(); ++k)
		unverified += one.loops[k]->at([&] { return one.transport->link_stats(k).unverified; });
	const auto again = one.lane(&LaneStats::fetches_asked_again);
	const bool ok = unverified >= 1 && f->error == std::errc::connection_aborted && f->ms(start) < 2500 && again == 1;
	std::printf("fetch-unverified: a reload trusting another CA ended %llu links; the fetch ended %s after %llu ms of 4000, asked again %llu %s\n",
				(unsigned long long)unverified, f->said().c_str(), (unsigned long long)f->ms(start), (unsigned long long)again,
				ok ? "ok" : "FAILED");
	one.stop();
	two.stop();
	return ok;
}

// A second ask waiting for its connection: the child host 2 stops itself in its reader, host 1's
// link ends dead, and the redial's TLS handshake waits on the stopped process; then remove_node(2)
// or drain() ends it connection_aborted at once (control: no-again-map, where fail() gives it the
// caller's outcome: not_connected, resource_unavailable_try_again).
bool fetch_waiting(bool drain) {
	const char *act = drain ? "drain()" : "remove_node(2)";
	Host one(1, 1);
	const auto child = spawn_child(one, "fetch-removed");
	if (!child.pid)
		return false;
	HostTransportOptions options;
	options.rpc.fetch_deadline = 10s;
	options.rpc.drain_deadline = 300ms;
	options.links.connection.dead_after = 1000ms;
	one.open({{2, {"127.0.0.1", child.port}}}, options);
	one.start();
	auto first = fetch_of(one, "small");
	until([&] { return first->done.load(); }, 10s);
	auto f = fetch_of(one, "frozen");
	const bool asked = until([&] { return one.lane(&LaneStats::fetches_asked_again) >= 1 || f->done; }, 10s);
	std::this_thread::sleep_for(300ms);
	const bool waiting = !f->done;
	const auto start = steady::now();
	if (drain)
		one.transport->drain();
	else
		one.control(2, [&] {
			one.transport->remove_node(2);
			return 0;
		});
	until([&] { return f->done.load(); }, 15s);
	const bool ok = first->bytes && asked && waiting && f->error == std::errc::connection_aborted && f->ms(start) < 500;
	std::printf("fetch-removed: %s with the second ask waiting for its connection (asked again %s, waiting %s): it ended %s after %llu ms %s\n",
				act, asked ? "yes" : "NO", waiting ? "yes" : "NO", f->said().c_str(), (unsigned long long)f->ms(start),
				ok ? "ok" : "FAILED");
	one.stop();
	::kill(child.pid, SIGCONT);
	::close(child.pipe);
	int status = 0;
	if (!until([&] { return ::waitpid(child.pid, &status, WNOHANG) == child.pid; }, 10s)) {
		::kill(child.pid, SIGKILL);
		::waitpid(child.pid, &status, 0);
	}
	return ok;
}

// remove_node(2) and drain() past drain_deadline end a fetch in flight connection_aborted, never
// asked again (control: ea48bc8, which ends them not_connected and resource_unavailable_try_again),
// and a second ask waiting for its connection too (fetch_waiting).
bool fetch_removed() {
	bool ok = fetch_waiting(false) & fetch_waiting(true);
	for (const bool drain : {false, true}) {
		Host one(1, 2), two(2, 2);
		HostTransportOptions client, server;
		client.rpc.drain_deadline = 300ms;
		server.rpc.reader = bytes_reader([&](std::string_view) -> std::optional<std::string> {
			std::this_thread::sleep_for(1500ms);
			return std::string("x");
		});
		one.open(addresses({&two}), client);
		two.open(addresses({&one}), server);
		one.start();
		two.start();
		const auto start = steady::now();
		auto f = fetch_of(one, "held");
		std::this_thread::sleep_for(200ms);
		if (drain)
			one.transport->drain();
		else
			one.control(2, [&] {
				one.transport->remove_node(2);
				return 0;
			});
		until([&] { return f->done.load(); }, 10s);
		const auto again = one.lane(&LaneStats::fetches_asked_again);
		const bool fine = f->error == std::errc::connection_aborted && f->ms(start) < 1000 && again == 0;
		std::printf("fetch-removed: %s with a fetch in flight: it ended %s after %llu ms, asked again %llu %s\n",
					drain ? "drain() past its 300 ms drain_deadline" : "remove_node(2)", f->said().c_str(),
					(unsigned long long)f->ms(start), (unsigned long long)again, fine ? "ok" : "FAILED");
		ok &= fine;
		one.stop();
		two.stop();
	}
	return ok;
}

// With no link ended, the oversize refusal leaves the connection alone: a 48 MiB reply over the
// 32 MiB fetch_bytes ends message_size and the 4 MiB beside it arrives on the same connection
// (control: oversize-aborts, whose refusal also aborts it). A run where a link ended dead or
// stuck proves nothing either way, and says so.
bool fetch_oversize() {
	const std::string expected = bytes_at(0, 4 << 20);
	Host one(1, 2), two(2, 2);
	HostTransportOptions client, server;
	client.rpc.fetch_bytes = 32 << 20;
	server.rpc.reader = bytes_reader([&](std::string_view name) -> std::optional<std::string> {
		if (name == "huge")
			return std::string(48 << 20, 'h');
		return expected;
	});
	one.open(addresses({&two}), client);
	two.open(addresses({&one}), server);
	one.start();
	two.start();
	auto warm = fetch_of(one, "big");
	until([&] { return warm->done.load(); }, 10s);
	const auto links = one.total(&HostTransportStats::links);
	auto huge = fetch_of(one, "huge"), big = fetch_of(one, "big");
	until([&] { return huge->done && big->done; }, 30s);
	std::this_thread::sleep_for(200ms);
	const auto stalled = one.total(&HostTransportStats::dead) + one.total(&HostTransportStats::stuck) +
						 two.total(&HostTransportStats::dead) + two.total(&HostTransportStats::stuck);
	const auto failed = one.total(&HostTransportStats::failed) + two.total(&HostTransportStats::failed);
	const auto again = one.lane(&LaneStats::fetches_asked_again);
	const bool kept = one.total(&HostTransportStats::links) == links && failed == 0 && again == 0;
	const bool ok = huge->error == std::errc::message_size && big->bytes == expected && (kept || stalled);
	std::printf("fetch-oversize: 48 MiB over 32 MiB %s, the 4 MiB beside it %s; links %llu then %llu, ended failed %llu, asked again %llu: "
				"the connection %s %s\n",
				huge->said().c_str(), big->bytes == expected ? "exact" : "NOT EXACT", (unsigned long long)links,
				(unsigned long long)one.total(&HostTransportStats::links), (unsigned long long)failed, (unsigned long long)again,
				kept ? "stayed" : stalled ? "ended in a stall: inconclusive" : "ENDED", ok ? "ok" : "FAILED");
	one.stop();
	two.stop();
	return ok;
}

// The ways a connection ends under a fetch (docs/mechanisms/rpc-lane.md, A fetch whose connection ends).
// fetch-budget (A7, transport-security F2): a served reply's bytes count in rpc_serving_bytes from
// before it is read until its call ends. Host 1, a peer that never reads, keeps 256 fetch Calls for
// a 384 KiB name in flight with a 1-byte window it never opens: host 2, with a 1 MiB serving pool,
// reads two and answers the other 254 `overloaded`. Meanwhile host 3's fetch of 128 KiB arrives
// exact, and its fetch of a name over fetch_bytes ends io_error without a read. Once host 1
// cancels, host 2's pool is back to 0.
bool fetch_budget() {
	constexpr std::size_t large = 384 << 10, small = 128 << 10, calls = 256;
	Host one(1, 1), two(2, 1), three(3, 1);
	HostTransportOptions server;
	server.rpc.serving_bytes = 1 << 20;
	server.rpc.fetch_bytes = 4 << 20;
	std::atomic<std::uint64_t> reads{0}, looked{0};
	server.rpc.reader = [&reads, &looked](std::string_view name) -> std::optional<FetchFile> {
		++looked;
		const std::uint64_t size = name == "large" ? large : name == "small" ? small : name == "huge" ? 8 << 20 : 0;
		if (!size)
			return std::nullopt;
		return FetchFile{size, [&reads, size] {
							 ++reads;
							 return bytes_at(0, size);
						 }};
	};
	one.open(addresses({&two, &three}));
	two.open(addresses({&one, &three}), server);
	three.open(addresses({&one, &two}));
	one.start();
	two.start();
	three.start();
	const auto &pool = two.transport->serving_pool();

	std::atomic<std::uint64_t> overloaded{0}, other{0}, ended{0}, twice{0};
	std::vector<RpcCall> held;
	auto dones = std::make_shared<std::vector<std::atomic<int>>>(calls);
	one.at(2, [&] {
		for (std::size_t i = 0; i != calls; ++i) {
			rpc::Events events;
			events.body = [](std::string_view, bool) {};  // never consumed: the window stays shut
			events.done = [&, dones, i](const rpc::Status &st) {
				twice += (*dones)[i]++ != 0;
				++ended;
				(st.outcome == rpc::Outcome::error && st.code == std::uint32_t(rpc::Code::overloaded) ? overloaded : other)++;
			};
			held.push_back(one.transport->call(2, fetch_method, {.deadline = rpc::Clock::now() + 60s, .window = 1, .total = 5}, "large",
											   std::move(events)));
		}
		return 0;
	});
	const bool refused = until([&] { return overloaded + other >= calls - 2 && looked >= calls; }, 20s);
	std::this_thread::sleep_for(200ms);  // a read past the budget would land here
	const std::uint64_t reads_held = reads.load();
	const std::size_t used_held = pool.used(), high = pool.high_water();
	auto honest = fetch_of(three, "small");
	const bool answered = until([&] { return honest->done.load(); }, 10s);
	auto huge = fetch_of(three, "huge");
	const bool refused_huge = until([&] { return huge->done.load(); }, 10s);
	const auto reads_before_cancel = reads.load();
	one.at(2, [&] {
		for (auto c : held)
			one.transport->stop(c, rpc::Code::cancelled);
		return 0;
	});
	const bool all_ended = until([&] { return ended == calls; }, 10s);
	const bool freed = until([&] { return pool.used() == 0; }, 10s);
	const bool honest_ok = answered && !honest->error && honest->bytes && *honest->bytes == bytes_at(0, small);
	const bool huge_ok = refused_huge && huge->error == std::make_error_code(std::errc::io_error) && reads_before_cancel == reads_held + 1;
	const bool ok = refused && reads_held == 2 && overloaded == calls - 2 && used_held <= pool.limit() && high <= pool.limit() &&
					honest_ok && huge_ok && all_ended && !twice && freed;
	std::printf("fetch-budget: %zu Calls never read: %llu read (want 2), %llu overloaded (want %zu), %llu other; serving pool %zu then, high water %zu of %zu; "
				"honest fetch of %zu: %s; over fetch_bytes: %s, reads %llu -> %llu; after the cancel %llu ended, %llu twice, pool %zu %s\n",
				calls, (unsigned long long)reads_held, (unsigned long long)overloaded.load(), calls - 2, (unsigned long long)other.load(), used_held, high,
				pool.limit(), small, honest->said().c_str(), huge->said().c_str(), (unsigned long long)reads_held,
				(unsigned long long)reads_before_cancel, (unsigned long long)ended.load(), (unsigned long long)twice.load(), pool.used(),
				ok ? "ok" : "FAILED");
	one.stop();
	two.stop();
	three.stop();
	return ok;
}

bool fetch_ends() { return fetch_waiting() & fetch_partial() & fetch_twice() & fetch_gone() & fetch_unverified() & fetch_removed() & fetch_oversize(); }

// The loop of `host` whose thread runs this, or -1.
int loop_here(const Host &host) {
	for (std::size_t k = 0; k != host.loops.size(); ++k)
		if (host.loops[k]->thread.get_id() == std::this_thread::get_id())
			return int(k);
	return -1;
}
// How many links `host`'s loop k established, dialed or accepted.
std::uint64_t established(Host &host, std::uint32_t k) {
	return host.loops[k]->at([&] { return host.transport->link_stats(k).established; });
}
// A call's end as the test sees it: its status and the loop its done ran on.
struct Ended {
	std::atomic<bool> done{false};
	std::atomic<int> on{-1};
	rpc::Status status;
	RpcCall call;  // on the call's loop
};
// A call whose response is consumed as it arrives, so an answered call ends ok.
std::shared_ptr<Ended> call_of(Host &from, NodeId to, rpc::MethodId method, std::string request, std::chrono::milliseconds deadline) {
	auto e = std::make_shared<Ended>();
	from.at(to, [&] {
		rpc::Events events;
		events.body = [e, &from](std::string_view bytes, bool) { from.transport->consume(e->call, bytes.size()); };
		events.done = [e, &from](const rpc::Status &s) {
			e->status = s;
			e->on = loop_here(from);
			e->done = true;
		};
		const auto n = request.size();
		e->call = from.transport->call(to, method, {.deadline = rpc::Clock::now() + deadline, .total = n}, std::move(request),
									   std::move(events));
		return 0;
	});
	return e;
}
// Prints one check of bulk-loops and returns it.
bool said(const char *what, bool value) {
	std::printf("bulk-loops: %s: %s\n", what, value ? "ok" : "FAILED");
	return value;
}

// The Events table (host-transport.md, Bulk loops), as values. Host 1 dials both lanes to host 2:
// each end's Control link is on the node's group loop and its Bulk link on its bulk loop, accepted
// ones included; a call's events, the served handler and the fetch reader run on bulk loops.
// Host 2 stops with a call outstanding: it ends connection_aborted on host 1's bulk loop, and node
// 2 is gone on each of host 1's group loops, on its own thread, never on the bulk loop.
bool placement() {
	constexpr std::uint32_t L = 2;
	Host one(1, L), two(2, L);
	std::atomic<int> read_on{-1}, served_on{-1}, gone_here{0}, gone_elsewhere{0};
	HostTransportOptions server;
	server.rpc.reader = bytes_reader([&](std::string_view) -> std::optional<std::string> {
		read_on = loop_here(two);
		return std::string("x");
	});
	one.open(addresses({&two}));
	two.open(addresses({&one}), server);
	two.transport->handle(hang, [&](RpcCall, const rpc::Incoming &) -> std::optional<rpc::Events> {
		served_on = loop_here(two);
		rpc::Events e;
		e.body = [](std::string_view, bool) {};
		return e;
	});
	const GroupId g = groups_on(L, 0, 1)[0];
	one.stores({g});
	two.stores({g});
	std::atomic<int> delivered{0};
	for (std::uint32_t k = 0; k != L; ++k) {
		two.transport->on_deliver(k, [&](const Received &) { return ++delivered, true; });
		one.transport->on_node_gone(k, [&, k](NodeId n) { (n == 2 && loop_here(one) == int(k) ? gone_here : gone_elsewhere)++; });
	}
	one.start();
	two.start();
	const auto at = one.transport->loop_of_group(g);
	one.post(at, [&] { one.transport->send(at, LinkLane::Control, FrameKind::control, {g, 1, 2}, 2, "control"); });
	const bool control = until([&] { return delivered >= 1; }, 10s);
	auto f = fetch_of(one, "any");
	const bool fetched = until([&] { return f->done.load(); }, 10s) && f->bytes == "x";
	auto c = call_of(one, 2, hang, "never answered", 30s);
	const bool served = until([&] { return served_on >= 0; }, 10s);
	const auto bulk1 = one.transport->bulk_loop_of_node(2), bulk2 = two.transport->bulk_loop_of_node(1);
	const auto control1 = one.transport->loop_of_node(2), control2 = two.transport->loop_of_node(1);
	bool placed = true;
	for (std::uint32_t k = 0; k != one.loops.size(); ++k) {
		placed &= established(one, k) == (k == control1) + (k == bulk1);
		placed &= established(two, k) == (k == control2) + (k == bulk2);
	}
	placed &= one.loops[bulk1]->at([&] { return one.transport->linked(bulk1, 2, LinkLane::Bulk); }) &&
			  one.loops[control1]->at([&] { return one.transport->linked(control1, 2, LinkLane::Control); }) &&
			  !one.loops[control1]->at([&] { return one.transport->linked(control1, 2, LinkLane::Bulk); });
	bool ok = said("placement: a group frame on Control and a fetch on Bulk", control && fetched && served);
	ok &= said("placement: each end's Control link on the node's group loop, its Bulk link on its bulk loop (dialed and accepted)", placed);
	ok &= said("placement: the fetch reader and the served handler ran on host 2's bulk loop",
			   read_on == int(bulk2) && served_on == int(bulk2));
	two.stop();
	const bool ended = until([&] { return c->done.load(); }, 10s);
	ok &= said("placement: host 2 stops: the call outstanding on its Bulk link ends connection_aborted on host 1's bulk loop",
			   ended && c->status.outcome == rpc::Outcome::connection_aborted && c->on == int(bulk1));
	const bool reported = until([&] { return gone_here.load() == int(L); }, 10s);
	std::this_thread::sleep_for(100ms);
	ok &= said("placement: node 2 gone on each group loop of host 1, on its own thread, and never on the bulk loop",
			   reported && gone_elsewhere == 0 && one.transport->stats(bulk1).gone == 0 && one.transport->stats(0).gone == 1 &&
				   one.transport->stats(1).gone == 1);
	std::printf("bulk-loops: placement: host 1 links by loop %llu/%llu/%llu, host 2 %llu/%llu/%llu; reader on %d, handler on %d; the call "
				"ended %d on loop %d; gone %d here, %d elsewhere\n",
				(unsigned long long)established(one, 0), (unsigned long long)established(one, 1), (unsigned long long)established(one, 2),
				(unsigned long long)two.transport->link_stats(0).established, (unsigned long long)two.transport->link_stats(1).established,
				(unsigned long long)two.transport->link_stats(2).established, read_on.load(), served_on.load(), int(c->status.outcome),
				c->on.load(), gone_here.load(), gone_elsewhere.load());
	one.stop();
	return ok;
}

// remove_node(2) on host 1's Control loop with a fetch in flight (host 2's reader holds its bulk
// loop 1.5 s): the fetch ends connection_aborted on host 1's bulk loop, never asked again; a call
// made after it ends not_connected there at once; and neither lane to node 2 is linked.
bool removed_mid_fetch() {
	Host one(1, 2), two(2, 2);
	HostTransportOptions server;
	server.rpc.reader = bytes_reader([&](std::string_view) -> std::optional<std::string> {
		std::this_thread::sleep_for(1500ms);
		return std::string("x");
	});
	one.open(addresses({&two}));
	two.open(addresses({&one}), server);
	one.start();
	two.start();
	std::atomic<int> fetched_on{-1};
	auto f = std::make_shared<Fetched>();
	one.at(2, [&] {
		one.transport->fetch(2, "held", [f, &fetched_on, &one](std::error_code e, std::optional<std::string> b) {
			fetched_on = loop_here(one);
			f->error = e;
			f->bytes = std::move(b);
			f->done = true;
		});
		return 0;
	});
	std::this_thread::sleep_for(300ms);  // the Call is out and the reader holds host 2's bulk loop
	const auto start = steady::now();
	one.control(2, [&] { return one.transport->remove_node(2), 0; });
	auto after = call_of(one, 2, echo, "after", 10s);
	const bool ended = until([&] { return f->done && after->done; }, 10s);
	const auto took = ms_since(start);
	const auto bulk = one.transport->bulk_loop_of_node(2), control = one.transport->loop_of_node(2);
	const bool unlinked = !one.loops[bulk]->at([&] { return one.transport->linked(bulk, 2, LinkLane::Bulk); }) &&
						  !one.loops[control]->at([&] { return one.transport->linked(control, 2, LinkLane::Control); });
	bool ok = said("remove-node: the fetch in flight ends connection_aborted on host 1's bulk loop, not asked again",
				   ended && f->error == std::errc::connection_aborted && fetched_on == int(bulk) && took < 1000 &&
					   one.lane(&LaneStats::fetches_asked_again) == 0);
	ok &= said("remove-node: a call after it ends not_connected on the bulk loop",
			   after->status.outcome == rpc::Outcome::not_connected && after->on == int(bulk));
	ok &= said("remove-node: neither lane to node 2 is linked", unlinked);
	std::printf("bulk-loops: remove-node: the fetch ended %s on loop %d after %llu ms; the call after %d on loop %d\n", f->said().c_str(),
				fetched_on.load(), (unsigned long long)took, int(after->status.outcome), after->on.load());
	one.stop();
	two.stop();
	return ok;
}

// remove_node(2) and admit_node(2) at its pin on host 1's Control loop while its bulk loop is
// busy, then a call: the bulk loop runs the remove, the admit's route and the call back to back,
// before its aborted link's end, and the call still dials a new link and completes, as a call
// does after a remove and an admit on one loop. Without the pin node 2 stays unpinned (pins
// policy, NodePins::admit) and no link of it is ever reserved.
bool readmitted() {
	Host one(1, 2), two(2, 2);
	Server server;
	one.open(addresses({&two}));
	two.open(addresses({&one}));
	server.install(*two.transport);
	one.start();
	two.start();
	auto first = call_of(one, 2, echo, "first", 10s);
	const bool up = until([&] { return first->done.load(); }, 10s) && first->status.outcome == rpc::Outcome::ok;
	const auto bulk = one.transport->bulk_loop_of_node(2);
	const auto before = established(one, bulk);
	one.post(bulk, [] { std::this_thread::sleep_for(200ms); });
	const auto address = addresses({&two}).at(2);
	one.control(2, [&] {
		one.transport->remove_node(2);
		one.transport->admit_node(2, address, pin_of("two"));
		return 0;
	});
	auto again = call_of(one, 2, echo, "again", 10s);
	const bool done = until([&] { return again->done.load(); }, 15s);
	const auto after = established(one, bulk);
	const bool ok = said("readmitted: remove_node and admit_node with the bulk loop busy, then a call: it completes on a new Bulk link",
						 up && done && again->status.outcome == rpc::Outcome::ok && again->on == int(bulk) && after == before + 1);
	std::printf("bulk-loops: readmitted: the first call ended %d; the call after ended %d on loop %d; Bulk links established on host "
				"1's bulk loop %llu, then %llu\n",
				int(first->status.outcome), int(again->status.outcome), again->on.load(), (unsigned long long)before,
				(unsigned long long)after);
	one.stop();
	two.stop();
	return ok;
}

// A Bulk link ends with a group's frames queued: host 2's bulk loop is held 1.5 s against host
// 1's 1 s dead_after, with data frames of 40,000 B against a 64 KiB window, so one is out and
// nine are queued when host 1 ends the link dead. The nine go on the next Bulk link, in order. A
// control frame every 100 ms, as Raft's heartbeats, dials again after a dial the old link won.
bool requeued() {
	constexpr std::uint32_t L = 2;
	Host one(1, L), two(2, L);
	HostTransportOptions client, server;
	client.window = server.window = 64 << 10;
	client.links.connection.dead_after = 1000ms;
	server.links.connection.keepalive = 100ms;
	one.open(addresses({&two}), client);
	two.open(addresses({&one}), server);
	const GroupId g = groups_on(L, 0, 1)[0];
	one.stores({g});
	two.stores({g});
	std::mutex mutex;
	std::vector<int> seen;  // the data frames' numbers, as delivered
	auto delivered = [&] {
		std::lock_guard hold(mutex);
		return seen;
	};
	for (std::uint32_t k = 0; k != L; ++k)
		two.transport->on_deliver(k, [&](const Received &r) {
			std::lock_guard hold(mutex);
			if (r.data)
				seen.push_back(int(static_cast<unsigned char>(r.payload[0])));
			return true;
		});
	one.start();
	two.start();
	const auto at = one.transport->loop_of_group(g);
	auto send = [&](int from, int to) {
		one.post(at, [&, from, to] {
			for (int i = from; i != to; ++i)
				one.transport->send(at, LinkLane::Bulk, FrameKind::data, {g, 1, 2}, 2, std::string(1, char(i)) + std::string(40'000, 'b'));
		});
	};
	send(0, 1);
	const bool up = until([&] { return !delivered().empty(); }, 10s);
	const auto bulk2 = two.transport->bulk_loop_of_node(1), bulk1 = one.transport->bulk_loop_of_node(2);
	two.post(bulk2, [] { std::this_thread::sleep_for(1500ms); });
	send(1, 11);
	const bool all = until([&] {
		one.post(at, [&] { one.transport->send(at, LinkLane::Bulk, FrameKind::control, {g, 1, 2}, 2, "beat"); });
		const auto now = delivered();
		return !now.empty() && now.back() == 10;
	}, 15s);
	const auto got = delivered();
	const auto dead = one.transport->stats(bulk1).dead.load();
	// 0, maybe 1 (read from the old connection once the loop goes on), then 2 to 10 in order.
	bool ordered = got.size() >= 10 && got.front() == 0;
	for (std::size_t i = 0; ordered && i != 9; ++i)
		ordered = got[got.size() - 9 + i] == int(i) + 2;
	ordered &= got.size() == 10 || (got.size() == 11 && got[1] == 1);
	std::string order;
	for (auto n : got)
		order += " " + std::to_string(n);
	const bool ok = said("requeued: a Bulk link ends dead with a group's frames queued: they go on the next link, in order",
						 up && all && dead >= 1 && ordered && established(one, bulk1) >= 2);
	std::printf("bulk-loops: requeued: links ended dead on host 1's bulk loop %llu, established there %llu; delivered%s\n",
				(unsigned long long)dead, (unsigned long long)established(one, bulk1), order.c_str());
	one.stop();
	two.stop();
	return ok;
}

// stop() on host 2 while its bulk loop is held 1.5 s in a send (SendStall, the reply of host 1's
// 4 MiB fetch): every loop of host 2 drains once that send returns, and host 1's fetch, asked
// again with no one to answer, ends connection_aborted.
bool stop_mid_send() {
	Host one(1, 2), two(2, 2);
	HostTransportOptions server;
	server.rpc.reader = bytes_reader([](std::string_view) -> std::optional<std::string> { return bytes_at(0, 4 << 20); });
	one.open(addresses({&two}));
	SendStall::armed = SendStall::fired = false;
	SendStall::ms = 1500;
	two.open(addresses({&one}), server, [](asio::ssl::context &tls) { SSL_CTX_set_msg_callback(tls.native_handle(), &SendStall::on); });
	one.start();
	two.start();
	SendStall::armed = true;
	auto f = fetch_of(one, "big");
	const bool fired = until([&] { return SendStall::fired.load(); }, 10s);
	const bool held_bulk = SendStall::loop_of(two) == int(two.transport->bulk_loop_of_node(1));
	const auto start = steady::now();
	two.transport->stop();
	bool drained = true;
	for (std::uint32_t k = 0; k != two.loops.size(); ++k)
		drained &= until([&] { return two.loops[k]->at([&] { return two.transport->drained(k); }); }, 10s);
	const auto took = ms_since(start);
	const bool ended = until([&] { return f->done.load(); }, 10s);
	bool ok = said("stop-mid-send: stop() with host 2's bulk loop held in a send: every loop drains once it returns",
				   fired && held_bulk && drained && took >= 1000);
	ok &= said("stop-mid-send: host 1's fetch, asked again with no one to answer, ends connection_aborted",
			   ended && f->error == std::errc::connection_aborted && one.lane(&LaneStats::fetches_asked_again) == 1);
	std::printf("bulk-loops: stop-mid-send: the send held host 2's loop %d; its loops drained %llu ms after stop(); the fetch ended %s\n",
				SendStall::loop_of(two), (unsigned long long)took, f->said().c_str());
	SendStall::armed = false;
	one.stop();
	two.stop();
	return ok;
}

// drain() on host 1 while its bulk loop is held 1.5 s in a send (SendStall, its own 4 MiB echo
// request): the echo completes exact, a call after drain() ends not_processed, the Bulk lane
// closes, and the Control link stays up and carries a group's frame.
bool drain_mid_send() {
	constexpr std::uint32_t L = 2;
	Host one(1, L), two(2, L);
	Server server;
	SendStall::armed = SendStall::fired = false;
	SendStall::ms = 1500;
	HostTransportOptions client;
	client.rpc.drain_deadline = 20s;  // past the echo's time under TSan load (3.6-6.4 s); the 5 s default is not
	one.open(addresses({&two}), client, [](asio::ssl::context &tls) { SSL_CTX_set_msg_callback(tls.native_handle(), &SendStall::on); });
	two.open(addresses({&one}));
	server.install(*two.transport);
	const GroupId g = groups_on(L, 0, 1)[0];
	one.stores({g});
	two.stores({g});
	std::atomic<int> delivered{0};
	for (std::uint32_t k = 0; k != L; ++k)
		two.transport->on_deliver(k, [&](const Received &) { return ++delivered, true; });
	one.start();
	two.start();
	const auto at = one.transport->loop_of_group(g);
	auto group_frame = [&] { one.post(at, [&] { one.transport->send(at, LinkLane::Control, FrameKind::control, {g, 1, 2}, 2, "c"); }); };
	group_frame();
	const bool control = until([&] { return delivered >= 1; }, 10s);
	SendStall::armed = true;
	auto big = start_call(one, 2, echo, 4 << 20, 30s);
	const bool fired = until([&] { return SendStall::fired.load(); }, 10s);
	const bool held_bulk = SendStall::loop_of(one) == int(one.transport->bulk_loop_of_node(2));
	one.transport->drain();
	auto late = start_call(one, 2, echo, 64, 10s);
	const bool done = until([&] { return big->done && late->done; }, 30s);
	const auto bulk = one.transport->bulk_loop_of_node(2), control_loop = one.transport->loop_of_node(2);
	const bool closed = until([&] { return one.loops[bulk]->at([&] { return one.transport->lanes_drained(bulk); }); }, 10s);
	group_frame();
	const bool still = until([&] { return delivered >= 2; }, 10s) &&
					   one.loops[control_loop]->at([&] { return one.transport->linked(control_loop, 2, LinkLane::Control); });
	bool ok = said("drain-mid-send: drain() with host 1's bulk loop held in a send: the echo in flight completes exact",
				   control && fired && held_bulk && done && big->status.outcome == rpc::Outcome::ok && big->received == 4 << 20 &&
					   !big->mismatched);
	ok &= said("drain-mid-send: a call after drain() ends not_processed, and the Bulk lane closes",
			   late->status.outcome == rpc::Outcome::not_processed && closed);
	ok &= said("drain-mid-send: the Control link stays up and carries a group's frame", still);
	std::printf("bulk-loops: drain-mid-send: the send held host 1's loop %d; the echo ended %d with %llu bytes; the late call %d; "
				"Bulk closed %s; Control up %s\n",
				SendStall::loop_of(one), int(big->status.outcome), (unsigned long long)big->received.load(), int(late->status.outcome),
				closed ? "yes" : "NO", still ? "yes" : "NO");
	SendStall::armed = false;
	one.stop();
	two.stop();
	return ok;
}

// A held link replaced by another boot of its node (host-connection.md, A held link of another
// boot): host 1 calls node 2 at C (boot c), whose handler never answers. Host 1's check then
// refuses c, and B (node 2, boot b) calls node 1: its Bulk dial replaces C's link, so the call on
// that link ends connection_aborted on host 1's bulk loop, as on any lost link, and C's served
// call ends; B's call completes, and host 1's next call to node 2 reaches B.
bool boot_replaced() {
	const auto served_by = [](Server &s) {
		std::lock_guard hold(s.mutex);
		return s.calls.size();
	};
	const auto boot = [](char ch) {
		Identity id{};
		id.fill(ch);
		return id;
	};
	std::atomic<bool> refuse_c{false};
	Server at_one, at_c, at_b;
	Host one(1, 2), c(2, 2), b(2, 2);
	HostTransportOptions o1, oc, ob;
	o1.links.boot = boot('a');
	oc.links.boot = boot('c');
	ob.links.boot = boot('b');
	o1.links.check_boot = [&refuse_c, c_boot = boot('c')](const NodeHello &peer, task::scheduler_ref) -> task::task<std::uint32_t> {
		co_return refuse_c && peer.boot == c_boot ? 7 : 0;
	};
	one.open(addresses({&c}), o1);
	c.open(addresses({&one}), oc);
	b.open(addresses({&one}), ob);
	at_one.install(*one.transport);
	at_c.install(*c.transport);
	at_b.install(*b.transport);
	one.start();
	c.start();
	b.start();
	auto held = call_of(one, 2, hang, "held", 30s);
	const bool served = until([&] { return at_c.last() != nullptr; }, 10s);
	refuse_c = true;
	auto from_b = call_of(b, 1, echo, "from b", 10s);
	const bool linked = until([&] { return from_b->done.load(); }, 10s) && from_b->status.outcome == rpc::Outcome::ok;
	const bool ended = served && until([&] { return held->done.load() && at_c.last()->done.load(); }, 10s);
	const auto bulk = one.transport->bulk_loop_of_node(2);
	auto next = call_of(one, 2, echo, "to b", 10s);
	const bool reached = until([&] { return next->done.load(); }, 10s) && next->status.outcome == rpc::Outcome::ok &&
						 at_b.last() != nullptr && served_by(at_c) == 1;
	std::uint64_t boot_refused = 0;
	for (std::uint32_t k = 0; k != one.loops.size(); ++k)
		boot_refused += one.loops[k]->at([&] { return one.transport->link_stats(k).boot_refused; });
	bool ok = said("boot-replaced: B's call to node 1 links while host 1 holds C's Bulk link", served && linked);
	ok &= said("boot-replaced: the call on C's link ends connection_aborted on host 1's bulk loop, and C's served call ends",
			   ended && held->status.outcome == rpc::Outcome::connection_aborted && held->on == int(bulk));
	ok &= said("boot-replaced: host 1's next call to node 2 reaches B; host 1 counted one refused boot", reached && boot_refused == 1);
	std::printf("bulk-loops: boot-replaced: B's call %d; the held call %d on loop %d (bulk %u); C's served call %s; the next call %d; "
				"boot_refused %llu\n",
				int(from_b->status.outcome), int(held->status.outcome), held->on.load(), bulk,
				at_c.last() && at_c.last()->done ? "ended" : "OPEN", int(next->status.outcome), (unsigned long long)boot_refused);
	one.stop();
	c.stop();
	b.stop();
	return ok;
}

// The Events table of host-transport.md's Bulk loops, row by row (accept, dial, Control and Bulk
// link ends, remove_node, stop() and drain() with a bulk loop mid-send), and a Bulk link replaced
// by another boot of its node.
bool bulk_loops() {
	return placement() & removed_mid_fetch() & readmitted() & requeued() & stop_mid_send() & drain_mid_send() & boot_replaced();
}

// T5: host 2's loop that does not read node 1's connection is held 2 s; calls served on the
// connection's loop keep their latency, since a lane frame never waits on another loop.
bool reader() {
	constexpr std::uint32_t L = 2;
	Host one(1, L), two(2, L);
	Server server;
	one.open(addresses({&two}));
	two.open(addresses({&one}));
	server.install(*two.transport);
	one.start();
	two.start();
	auto warm = start_call(one, 2, echo, 64, 10s);
	const bool warmed = until([&] { return warm->done.load(); }, 10s);
	const auto other = 1 - two.transport->loop_of_node(1);
	std::atomic<bool> held{true};
	two.post(other, [&] {
		while (held)
			std::this_thread::sleep_for(1ms);
	});
	std::uint64_t worst = 0;
	bool all = true;
	for (int i = 0; i != 10; ++i) {
		auto c = start_call(one, 2, echo, 4096, 10s);
		all &= until([&] { return c->done.load(); }, 5s) && c->status.outcome == rpc::Outcome::ok && !c->mismatched;
		worst = std::max<std::uint64_t>(worst, std::uint64_t(std::chrono::duration_cast<std::chrono::milliseconds>(c->finished - c->started).count()));
	}
	held = false;
	const bool ok = warmed && all && worst < 200;
	std::printf("reader: with host 2's other loop held, 10 calls completed %s, the slowest in %llu ms %s\n", all ? "yes" : "NO",
				(unsigned long long)worst, ok ? "ok" : "FAILED");
	one.stop();
	two.stop();
	return ok;
}

int main(int argc, char **argv) {
	if (argc != 3 && argc != 4) {
		std::fprintf(stderr, "usage: %s <fixture dir> calls|group-full|call-full|lane-only|stream|local-throw|stalled-peer|hold|idle-race|shutdown|peer-shutdown|fetch|fetch-stall|bulk-loops|boot-replaced|reader|stop-drain|fetch-budget\n", argv[0]);
		return 2;
	}
#ifndef SO_NOSIGPIPE
	std::signal(SIGPIPE, SIG_IGN);  // the host's duty where SO_NOSIGPIPE is missing (connection.h)
#endif
	fixture = argv[1];
	const std::string which = argv[2];
	self = argv[0];
	watchdog(std::chrono::seconds(120));
	if (which == "serve-stopped" && argc == 4)
		return serve_stopped(std::uint16_t(std::strtoul(argv[3], nullptr, 10)));
	bool ok;
	if (which == "calls")
		ok = calls();
	else if (which == "group-full")
		ok = group_full();
	else if (which == "call-full")
		ok = call_full();
	else if (which == "lane-only")
		ok = lane_only();
	else if (which == "stream")
		ok = stream();
	else if (which == "local-throw")
		ok = local_throw();
	else if (which == "stalled-peer")
		ok = stalled_peer();
	else if (which == "hold")
		ok = hold();
	else if (which == "idle-race")
		ok = idle_race();
	else if (which == "reader")
		ok = reader();
	else if (which == "shutdown")
		ok = shutdown();
	else if (which == "peer-shutdown")
		ok = peer_shutdown();
	else if (which == "fetch")
		ok = fetch() & fetch_dead() & fetch_ends();
	else if (which == "bulk-loops")
		ok = bulk_loops();
	else if (which == "boot-replaced")  // bulk-loops' part alone, for its control
		ok = boot_replaced();
	else if (which == "fetch-stall")
		ok = fetch(3000ms);
	else if (which == "fetch-dead")  // fetch's parts alone, for their controls
		ok = fetch_dead();
	else if (which == "fetch-waiting")
		ok = fetch_waiting();
	else if (which == "fetch-partial")
		ok = fetch_partial();
	else if (which == "fetch-twice")
		ok = fetch_twice();
	else if (which == "fetch-gone")
		ok = fetch_gone();
	else if (which == "fetch-unverified")
		ok = fetch_unverified();
	else if (which == "fetch-removed")
		ok = fetch_removed();
	else if (which == "fetch-oversize")
		ok = fetch_oversize();
	else if (which == "fetch-budget")
		ok = fetch_budget();
	else if (which == "stop-drain")
		ok = stop_drain();
	else
		return 2;
	std::fflush(stdout);
	return ok ? 0 : 1;
}

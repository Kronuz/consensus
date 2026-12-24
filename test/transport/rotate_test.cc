// A rotating reload (HostTransport::reload with Reload::rotate; docs/mechanisms/rpc-lane.md,
// Rotation) over loopback with the TLS fixture, every loop on its own thread:
//   calls      C1, C2, C6: a call held across a rotate at host 1 is answered ok, byte-equal; a call
//              placed during the drain at each end waits and is answered ok on the next link, after
//              the held call; one placed after the drain also ok; no call ends connection_aborted,
//              rotate_aborted 0, Links unverified 0, and each end established Bulk twice (controls:
//              rotate-early-redial, rotate-by-retire)
//   peer-calls C3: host 2's calls that host 1 had not started when it sent Drain end not_processed
//              at host 2, by count: host 2's ok equal host 1's served, ok + not_processed all of them
//   drain-by   C7: a call outliving the rotation's drain_by ends connection_aborted with
//              rotate_aborted 1, at drain_by (control: rotate-drain-by-ignored)
//   handshake  C4: a Bulk dial held after its TLS handshake across a rotate becomes a link that
//              moves at once: the call waiting for it is answered ok on the next link, 0 aborts
//              (control: rotate-stale-kept)
//   control    C5: every control frame queued before a rotate, and those sent while the Control link
//              closes, arrive once (control: rotate-skips-control)
//   redial     R4's bound: one Bulk frame queued to a peer whose every TLS handshake fails dials
//              at most twice in 3 s, and remove_node drops it (controls: redial-after-failed,
//              remove-keeps-frames); to a peer refusing every hello it redials only within
//              dead_after and one redial spacing of the first refusal, at least twice (controls:
//              redial-unbounded, frames-not-waiting)
//   stream-caller, stream-server, stream-both, stream-paced-caller, stream-paced-server: a 16 MiB
//              streamed echo started before a rotation at host 1, host 2 or both, its request held
//              at 2 MiB until the rotation ran, then written at once or in 28 rounds, ends ok whole
//              and in order within drain_by; the old link closes gracefully, rotate_aborted 0
//   applied    C8: `applied` runs once, on loop 0, after every loop ran the reload; a held loop
//              delays it (control: applied-early)
//   consensus_transport_rotate_test <fixture dir> case
#include "rpc_hosts.h"
#include <csignal>
#include <cstring>
#include <set>

namespace {
bool ok = true;
void check(const char *which, bool value, const char *what) {
	std::printf("%s: %s: %s\n", which, what, value ? "ok" : "FAILED");
	ok &= value;
}
char byte_at(std::uint64_t offset) { return char((offset * 2654435761u) >> 13); }
std::string bytes_at(std::uint64_t offset, std::size_t n) {
	std::string s(n, '\0');
	for (std::size_t i = 0; i != n; ++i)
		s[i] = byte_at(offset + i);
	return s;
}

// One call as its caller sees it.
struct Seen {
	std::atomic<bool> done{false};
	std::atomic<int> ends{0};
	rpc::Status status;
	std::string body;
	steady::time_point finished;
};
// Methods each host serves: 7 echoes its request at once; 10 echoes it once the test releases it.
constexpr rpc::MethodId echo = 7, held = 10;
struct Server {
	std::mutex mutex;
	std::vector<RpcCall> waiting;  // held calls read whole, not yet answered
	std::vector<std::string> requests;
	std::atomic<std::uint64_t> served{0}, read{0};
	void install(HostTransport &t) {
		for (auto method : {echo, held})
			t.handle(method, [this, &t, method](RpcCall c, const rpc::Incoming &) -> std::optional<rpc::Events> {
				auto request = std::make_shared<std::string>();
				rpc::Events e;
				e.body = [this, &t, c, method, request](std::string_view bytes, bool end) {
					request->append(bytes);
					t.consume(c, bytes.size());
					if (!end)
						return;
					++read;
					if (method == held) {
						std::lock_guard hold(mutex);
						waiting.push_back(c);
						requests.push_back(*request);
						return;
					}
					t.total(c, request->size());
					t.write(c, *request, true);
				};
				e.done = [this](const rpc::Status &s) { served += s.outcome == rpc::Outcome::ok; };
				return e;
			});
	}
	// On the calls' loop: answers every held call with its request.
	void release(Host &host, NodeId caller) {
		host.at(caller, [&] {
			std::lock_guard hold(mutex);
			for (std::size_t i = 0; i != waiting.size(); ++i) {
				host.transport->total(waiting[i], requests[i].size());
				host.transport->write(waiting[i], requests[i], true);
			}
			waiting.clear();
			requests.clear();
			return 0;
		});
	}
	std::size_t held_count() {
		std::lock_guard hold(mutex);
		return waiting.size();
	}
};
// A call from `from` to `to` of `n` request bytes (one chunk), its body gathered.
std::shared_ptr<Seen> start_call(Host &from, NodeId to, rpc::MethodId method, std::size_t n, std::chrono::milliseconds deadline = 20s) {
	auto seen = std::make_shared<Seen>();
	from.at(to, [&] {
		rpc::Events e;
		auto &t = *from.transport;
		auto call = std::make_shared<RpcCall>();
		e.body = [&t, seen, call](std::string_view bytes, bool) {
			seen->body.append(bytes);
			t.consume(*call, bytes.size());
		};
		e.done = [seen](const rpc::Status &s) {
			seen->status = s;
			seen->finished = steady::now();
			++seen->ends;
			seen->done = true;
		};
		*call = t.call(to, method, {.deadline = rpc::Clock::now() + deadline, .total = n}, bytes_at(0, n), std::move(e));
		return 0;
	});
	return seen;
}
bool answered(const Seen &s, std::size_t n) {
	return s.done && s.ends == 1 && s.status.outcome == rpc::Outcome::ok && s.body == bytes_at(0, n);
}
void watchdog(std::chrono::seconds limit) {
	std::thread([limit] {
		std::this_thread::sleep_for(limit);
		std::printf("HUNG after %llds\n", (long long)limit.count());
		std::fflush(stdout);
		std::_Exit(3);
	}).detach();
}
// The loop's counter of `which`, summed over the host's loops.
std::uint64_t links_unverified(Host &h) {
	std::uint64_t sum = 0;
	for (std::uint32_t k = 0; k != h.loops.size(); ++k)
		sum += h.loops[k]->at([&] { return h.transport->link_stats(k).unverified; });
	return sum;
}
// A rotating reload of `h` with its own certificate; waits for `applied`.
bool rotate(Host &h, std::chrono::milliseconds by = 10s) {
	auto applied = std::make_shared<std::atomic<int>>(0);
	h.transport->reload(context(names[h.node]), {.rotate = true, .drain_by = by, .applied = [applied] { ++*applied; }});
	return until([&] { return applied->load() == 1; }, 5s);
}

struct Pair {
	Host one{1, 2}, two{2, 2};
	Server at_one, at_two;
	explicit Pair(HostTransportOptions options = {}, std::function<void(HostTransportOptions &, NodeId)> tune = {}) {
		auto o1 = options, o2 = options;
		if (tune) {
			tune(o1, 1);
			tune(o2, 2);
		}
		one.open(addresses({&two}), o1);
		two.open(addresses({&one}), o2);
		at_one.install(*one.transport);
		at_two.install(*two.transport);
	}
	void start() {
		one.start();
		two.start();
	}
	std::uint64_t bulk_links(Host &h, NodeId peer) { return h.transport->stats(h.transport->bulk_loop_of_node(peer)).links; }
};

void calls() {
	const char *c = "calls";
	Pair p;
	p.start();
	auto &one = p.one, &two = p.two;
	auto first = start_call(one, 2, echo, 1000);
	check(c, until([&] { return first->done.load(); }, 10s) && answered(*first, 1000), "a first echo links Bulk");
	auto h = start_call(one, 2, held, 64 << 10);
	check(c, until([&] { return p.at_two.held_count() == 1; }, 5s), "a 64 KiB call is held by host 2's handler");
	const auto frames_in = two.lane(&LaneStats::frames_in);
	check(c, rotate(one), "host 1 rotates; applied runs");
	auto during_one = start_call(one, 2, echo, 4096);
	check(c, until([&] { return two.lane(&LaneStats::frames_in) > frames_in; }, 5s), "host 1's Drain reaches host 2");
	auto during_two = start_call(two, 1, echo, 4096);
	std::this_thread::sleep_for(200ms);
	check(c, !during_one->done && !during_two->done && !h->done, "the calls placed during the drain wait behind the held call");
	p.at_two.release(two, 1);
	check(c, until([&] { return h->done && during_one->done && during_two->done; }, 10s), "every call ends");
	check(c, answered(*h, 64 << 10), "C1: the held call is answered ok, its body byte-equal");
	check(c, answered(*during_one, 4096) && answered(*during_two, 4096), "C2: the calls placed during the drain, at each end, are answered ok");
	check(c, h->finished <= during_one->finished && h->finished <= during_two->finished, "C2: only after the held call's answer");
	auto after = start_call(one, 2, echo, 4096);
	check(c, until([&] { return after->done.load(); }, 10s) && answered(*after, 4096), "C2: a call placed after the drain is answered ok");
	const auto k1 = one.transport->bulk_loop_of_node(2), k2 = two.transport->bulk_loop_of_node(1);
	std::printf("calls: host 1 Bulk links %llu rotated %llu retired %llu; host 2 Bulk links %llu\n", (unsigned long long)p.bulk_links(one, 2),
				(unsigned long long)one.transport->stats(k1).rotated, (unsigned long long)one.lane(&LaneStats::retired),
				(unsigned long long)p.bulk_links(two, 1));
	check(c, p.bulk_links(one, 2) == 2 && p.bulk_links(two, 1) == 2 && one.transport->stats(k1).rotated == 1 && two.transport->stats(k2).rotated == 0,
		  "the old link moved once and each end established the next");
	check(c, one.ended(rpc::Outcome::connection_aborted) == 0 && two.ended(rpc::Outcome::connection_aborted) == 0 &&
				 one.total(&HostTransportStats::rotate_aborted) == 0 && links_unverified(one) == 0 && links_unverified(two) == 0,
		  "C6: connection_aborted 0, rotate_aborted 0, Links unverified 0");
	one.stop();
	two.stop();
}

void peer_calls() {
	const char *c = "peer-calls";
	Pair p;
	p.start();
	auto &one = p.one, &two = p.two;
	auto h = start_call(one, 2, held, 1024);
	check(c, until([&] { return p.at_two.held_count() == 1; }, 5s), "a call holds the link");
	constexpr int K = 16;
	// Host 1's bulk loop held while host 2's calls go out and the rotate is posted behind them.
	std::promise<void> go;
	auto gate = go.get_future().share();
	const auto k1 = one.transport->bulk_loop_of_node(2);
	one.post(k1, [gate] { gate.wait(); });
	std::vector<std::shared_ptr<Seen>> calls;
	for (int i = 0; i != K; ++i)
		calls.push_back(start_call(two, 1, echo, 512));
	std::this_thread::sleep_for(100ms);
	auto applied = std::make_shared<std::atomic<int>>(0);
	one.transport->reload(context("one"), {.rotate = true, .applied = [applied] { ++*applied; }});
	go.set_value();
	check(c, until([&] { return applied->load() == 1; }, 5s), "the rotate runs");
	check(c, until([&] { return std::all_of(calls.begin(), calls.end(), [](auto &s) { return s->done.load(); }); }, 10s), "host 2's calls end");
	p.at_two.release(two, 1);
	check(c, until([&] { return h->done.load(); }, 10s) && answered(*h, 1024), "the held call is answered ok");
	std::uint64_t answered_ok = 0, refused = 0, other = 0;
	for (auto &s : calls)
		(s->status.outcome == rpc::Outcome::ok ? answered_ok : s->status.outcome == rpc::Outcome::not_processed ? refused : other) += 1;
	const auto served = p.at_one.served.load();
	std::printf("peer-calls: of %d calls, %llu ok (host 1 served %llu), %llu not_processed, %llu other\n", K, (unsigned long long)answered_ok,
				(unsigned long long)served, (unsigned long long)refused, (unsigned long long)other);
	check(c, other == 0 && answered_ok == served && answered_ok + refused == K, "C3: host 1's unstarted calls end not_processed at host 2, by count");
	check(c, refused > 0, "C3: some call was unstarted at the Drain");
	check(c, two.ended(rpc::Outcome::connection_aborted) == 0 && one.ended(rpc::Outcome::connection_aborted) == 0, "no call ends connection_aborted");
	one.stop();
	two.stop();
}

void drain_by() {
	const char *c = "drain-by";
	Pair p;
	p.start();
	auto &one = p.one, &two = p.two;
	auto h = start_call(one, 2, held, 1024, 20s);
	check(c, until([&] { return p.at_two.held_count() == 1; }, 5s), "a call is held");
	const auto at = steady::now();
	check(c, rotate(one, 300ms), "host 1 rotates with drain_by 300 ms");
	check(c, until([&] { return h->done.load(); }, 10s), "the held call ends");
	const auto took = std::chrono::duration_cast<std::chrono::milliseconds>(h->finished - at).count();
	std::printf("drain-by: the held call ended %lld ms after the rotate with outcome %d; rotate_aborted %llu\n", (long long)took,
				int(h->status.outcome), (unsigned long long)one.total(&HostTransportStats::rotate_aborted));
	check(c, h->status.outcome == rpc::Outcome::connection_aborted && took >= 250 && took < 2000, "C7: it ends connection_aborted at drain_by");
	check(c, one.total(&HostTransportStats::rotate_aborted) == 1, "C7: rotate_aborted 1");
	auto after = start_call(one, 2, echo, 1024);
	check(c, until([&] { return after->done.load(); }, 10s) && answered(*after, 1024), "the next call is answered ok on a new link");
	one.stop();
	two.stop();
}

// One end's stream of a call, written within the peer's credit each time credit arrives, up to
// `limit`; on the call's loop.
struct Stream {
	std::shared_ptr<RpcCall> call = std::make_shared<RpcCall>();
	std::uint64_t total = 0, sent = 0, limit = ~std::uint64_t{0};
	std::atomic<std::uint64_t> received{0}, mismatched{0};
	std::atomic<bool> done{false}, failed{false};
	std::atomic<int> ends{0};
	rpc::Status status;
	steady::time_point finished;
	void pump(HostTransport &t) {
		try {
			while (sent < std::min(total, limit)) {
				const auto n = std::min<std::uint64_t>(t.sendable(*call), std::min(total, limit) - sent);
				if (!n)
					return;
				t.write(*call, bytes_at(sent, n), sent + n == total);
				sent += n;
			}
		} catch (const std::exception &e) {
			std::printf("write failed: %s\n", e.what());
			failed = true;
		}
	}
	// Checks each byte of the peer's stream against the generator and consumes it at once.
	static rpc::Events events(HostTransport &t, const std::shared_ptr<Stream> &self, std::function<void(bool)> on_end = {}) {
		rpc::Events e;
		e.body = [&t, self, on_end](std::string_view bytes, bool end) {
			for (std::size_t i = 0; i != bytes.size(); ++i)
				self->mismatched += bytes[i] != byte_at(self->received + i);
			self->received += bytes.size();
			t.consume(*self->call, bytes.size());
			if (on_end)
				on_end(end);
		};
		e.credit = [&t, self] { self->pump(t); };
		e.done = [self](const rpc::Status &s) {
			self->status = s;
			self->finished = steady::now();
			++self->ends;
			self->done = true;
		};
		return e;
	}
};
// Method 11: echoes a streamed request back as a stream once it is read whole.
constexpr rpc::MethodId streamed = 11;
void install_stream(HostTransport &t, std::shared_ptr<Stream> &served) {
	t.handle(streamed, [&t, &served](RpcCall c, const rpc::Incoming &in) -> std::optional<rpc::Events> {
		auto s = std::make_shared<Stream>();
		*s->call = c;
		served = s;
		const auto total = in.total;
		return Stream::events(t, s, [&t, s, total](bool end) {
			if (!end)
				return;
			s->total = total;
			t.total(*s->call, total);
			s->pump(t);
		});
	});
}
// A call started before a rotation at `rotating` (1, 2, or 3 for both), its request and its answer
// each larger than a feed round and the connection's queue, its request held at 2 MiB until the
// rotation ran: it completes whole and in order within drain_by, and the old link closes
// gracefully (rpc-lane.md, Rotation).
void stream(const char *c, int rotating, bool paced = false) {
	constexpr std::uint64_t total = 16 << 20, held_at = 2 << 20;
	constexpr auto by = 10s;
	Pair p;
	std::shared_ptr<Stream> served;
	install_stream(*p.two.transport, served);
	p.start();
	auto &one = p.one, &two = p.two;
	auto first = start_call(one, 2, echo, 1000);
	check(c, until([&] { return first->done.load(); }, 10s) && answered(*first, 1000), "a first echo links Bulk");
	auto s = std::make_shared<Stream>();
	one.at(2, [&] {
		auto &t = *one.transport;
		s->total = total;
		s->limit = held_at;
		s->sent = 1024;
		*s->call = t.call(2, streamed, {.deadline = rpc::Clock::now() + 60s, .total = total}, bytes_at(0, 1024), Stream::events(t, s));
		s->pump(t);
		return 0;
	});
	const auto read_to = [&] { return two.at(1, [&] { return served ? served->received.load() : 0; }); };
	check(c, until([&] { return read_to() == held_at; }, 10s), "host 2 reads the request's first 2 MiB");
	const auto at = steady::now();
	if (rotating & 1)
		check(c, rotate(one, by), "host 1 rotates");
	if (rotating & 2)
		check(c, rotate(two, by), "host 2 rotates");
	// Paced: the rest in 28 rounds of 512 KiB, each written once host 2 read the last, so the call
	// idles mid-stream between rounds while the lane drains; a round count, not a rate. Or at once.
	int rounds = 0;
	for (std::uint64_t limit = held_at; limit < total; ++rounds) {
		limit = paced ? std::min(total, limit + (512 << 10)) : total;
		one.at(2, [&] {
			s->limit = limit;
			s->pump(*one.transport);
			return 0;
		});
		if (paced && limit < total && !until([&] { return read_to() == limit; }, by))
			break;
	}
	const bool ended = until([&] { return s->done.load(); }, 20s);
	const auto took = std::chrono::duration_cast<std::chrono::milliseconds>((ended ? s->finished : steady::now()) - at).count();
	const auto request = read_to(), mismatched = s->mismatched + two.at(1, [&] { return served->mismatched.load(); });
	std::printf("%s: the call ended %d after %lld ms: request %llu of %llu at host 2, answer %llu, mismatched %llu; rotate_aborted %llu %llu\n", c,
				ended ? int(s->status.outcome) : -1, (long long)took, (unsigned long long)request, (unsigned long long)total,
				(unsigned long long)s->received.load(), (unsigned long long)mismatched,
				(unsigned long long)one.total(&HostTransportStats::rotate_aborted), (unsigned long long)two.total(&HostTransportStats::rotate_aborted));
	check(c, rounds == (paced ? 28 : 1), "the rest of the request is written after the rotation ran, in its rounds");
	check(c, ended && s->ends == 1 && s->status.outcome == rpc::Outcome::ok && !s->failed, "the call started before the rotation ends ok");
	check(c, request == total && s->received == total && !mismatched, "its request and its answer arrive whole and in order");
	check(c, took < std::chrono::duration_cast<std::chrono::milliseconds>(by).count(), "within drain_by");
	check(c, one.total(&HostTransportStats::rotate_aborted) == 0 && two.total(&HostTransportStats::rotate_aborted) == 0 &&
				 one.ended(rpc::Outcome::connection_aborted) == 0 && two.ended(rpc::Outcome::connection_aborted) == 0,
		  "rotate_aborted 0, connection_aborted 0");
	check(c, one.total(&HostTransportStats::failed) == 0 && two.total(&HostTransportStats::failed) == 0 &&
				 one.total(&HostTransportStats::dead) == 0 && two.total(&HostTransportStats::dead) == 0,
		  "the old link closed gracefully: no link failed or dead");
	auto after = start_call(one, 2, echo, 4096);
	check(c, until([&] { return after->done.load(); }, 10s) && answered(*after, 4096), "a call after it is answered ok on the next link");
	check(c, p.bulk_links(one, 2) == 2 && p.bulk_links(two, 1) == 2, "the old link closed and each end established the next");
	one.stop();
	two.stop();
}

std::atomic<bool> hold_armed{false}, hold_reached{false}, hold_released{false};
std::optional<task::scheduler_ref> hold_loop;
void handshake() {
	const char *c = "handshake";
	HostTransportOptions options;
	options.links.connection.handshaken = [](const Connection &connection) -> task::task<void> {
		if (!connection.dialer() || !hold_armed.exchange(false))
			co_return;
		hold_reached = true;
		while (!hold_released) {
			late_deadline step(*hold_loop, 5ms);
			co_await step.wait();
		}
	};
	Pair p(options, [](HostTransportOptions &o, NodeId n) {
		if (n == 2)
			o.links.connection.handshaken = {};
	});
	auto &one = p.one, &two = p.two;
	const auto k1 = one.transport->bulk_loop_of_node(2);
	hold_loop = task::scheduler_ref::of(one.loops[k1]->scheduler);
	p.start();
	hold_armed = true;
	auto call = start_call(one, 2, echo, 2048);
	check(c, until([&] { return hold_reached.load(); }, 5s), "host 1's dial is held after its TLS handshake");
	check(c, rotate(one), "host 1 rotates meanwhile");
	hold_released = true;
	check(c, until([&] { return call->done.load(); }, 10s), "the call ends");
	std::printf("handshake: host 1 Bulk links %llu rotated %llu; the call's outcome %d; host 2 served %llu\n",
				(unsigned long long)p.bulk_links(one, 2), (unsigned long long)one.transport->stats(k1).rotated, int(call->status.outcome),
				(unsigned long long)p.at_two.served.load());
	check(c, answered(*call, 2048) && p.at_two.served == 1, "C4: the waiting call is answered ok, served once");
	check(c, one.transport->stats(k1).rotated == 1 && p.bulk_links(one, 2) == 2, "C4: the link from the held handshake moved at once; the next carried the call");
	check(c, one.ended(rpc::Outcome::connection_aborted) == 0 && one.total(&HostTransportStats::rotate_aborted) == 0, "C4: 0 aborts");
	one.stop();
	two.stop();
}

// Sums a host's LinkStats counter over its loops, each read on its own loop (LinkStats are loop-owned).
std::uint64_t links_total(const Host &h, std::uint64_t LinkStats::*counter) {
	std::uint64_t sum = 0;
	for (std::uint32_t k = 0; k != h.loops.size(); ++k)
		sum += h.loops[k]->at([&] { return h.transport->link_stats(k).*counter; });
	return sum;
}
void queue_frame(Host &h, NodeId to) {
	const GroupId g = groups_on(h.groups, 0, 1)[0];
	h.stores({g});
	h.loops[0]->at([&] {
		send_transfer(*h.transport, 0, g, h.node, to, to, std::string("RFTXFR01") + std::string(1000, 'x'));
		return 0;
	});
}
void redial() {
	const char *c = "redial";
	{
		asio::io_context io;
		tcp::acceptor dead(io, {asio::ip::address_v4::loopback(), 0});  // accepts and closes: every handshake fails
		std::atomic<int> accepts{0};
		std::function<void()> next = [&] {
			dead.async_accept([&](asio::error_code e, tcp::socket s) {
				if (e)
					return;
				++accepts;
				asio::error_code ignored;
				s.close(ignored);
				next();
			});
		};
		next();
		auto guard = asio::make_work_guard(io);
		std::thread t([&] { io.run(); });
		Host one(1, 1);
		one.open({{2, PeerAddress{"127.0.0.1", dead.local_endpoint().port()}}});
		one.start();
		queue_frame(one, 2);
		std::this_thread::sleep_for(3s);
		const int dials = accepts.load();
		const auto dropped = one.total(&HostTransportStats::dropped);
		one.control(2, [&] {
			one.transport->remove_node(2);
			return 0;
		});
		const bool gone = until([&] { return one.total(&HostTransportStats::dropped) == dropped + 1; }, 2s);
		std::printf("redial: failed handshakes: %d dials in 3 s with one frame queued; remove_node dropped %llu\n", dials,
					(unsigned long long)(one.total(&HostTransportStats::dropped) - dropped));
		check(c, dials >= 1 && dials <= 2, "a frame queued to a peer whose handshakes fail dials at most twice");
		check(c, gone, "remove_node drops the removed node's queued frame");
		one.stop();
		guard.reset();
		io.stop();
		t.join();
	}
	{
		HostTransportOptions o1, o2;
		o1.links.connection.dead_after = 1000ms;  // the lost-dial window: 1,000 + 200 ms
		o2.links.check_boot = [](const NodeHello &, task::scheduler_ref) -> task::task<std::uint32_t> { co_return 1; };
		Host one(1, 1), two(2, 1);
		one.open(addresses({&two}), o1);
		two.open(addresses({&one}), o2);
		one.start();
		two.start();
		queue_frame(one, 2);
		std::this_thread::sleep_for(2500ms);
		const auto early = links_total(two, &LinkStats::boot_refused);
		std::this_thread::sleep_for(2500ms);
		const auto late = links_total(two, &LinkStats::boot_refused);
		std::printf("redial: refused hellos: %llu dials in 2.5 s, %llu more in the next 2.5 s\n", (unsigned long long)early,
					(unsigned long long)(late - early));
		check(c, early >= 2 && early <= 10, "lost dials redial for the queued frame within the window");
		check(c, late == early, "and stop past it");
		one.stop();
		two.stop();
	}
}

void control() {
	const char *c = "control";
	Pair p;
	auto &one = p.one, &two = p.two;
	const auto g = groups_on(2, 1, 1)[0];
	one.stores({g});
	two.stores({g});
	std::atomic<std::uint64_t> delivered{0}, duplicates{0}, gone{0};
	std::mutex seen_mutex;
	std::set<std::string> seen;
	const auto k = two.transport->loop_of_group(g);
	two.transport->on_deliver(k, [&](const Received &r) {
		std::lock_guard hold(seen_mutex);
		duplicates += !seen.insert(r.payload).second;
		++delivered;
		return true;
	});
	for (std::uint32_t j = 0; j != 2; ++j)
		two.transport->on_node_gone(j, [&](NodeId) { ++gone; });
	p.start();
	const auto kg = one.transport->loop_of_group(g);
	auto send = [&](int from, int n) {
		one.post(kg, [&, from, n] {
			for (int i = from; i != from + n; ++i)
				one.transport->send(kg, LinkLane::Control, FrameKind::control, {g, 1, 2}, 2, "frame " + std::to_string(i));
		});
	};
	send(0, 1);
	check(c, until([&] { return delivered.load() == 1; }, 10s), "a first frame links Control");
	send(1, 40);
	auto applied = std::make_shared<std::atomic<int>>(0);
	one.transport->reload(context("one"), {.rotate = true, .applied = [applied] { ++*applied; }});
	send(41, 10);  // behind the rotate on the group loop: the link is closing
	check(c, until([&] { return applied->load() == 1; }, 5s), "host 1 rotates");
	send(51, 10);
	check(c, until([&] { return delivered.load() == 61; }, 10s), "C5: the 40 frames queued before the rotate and the 20 sent during the close arrive");
	std::this_thread::sleep_for(200ms);
	const auto links_one = one.transport->stats(kg).links.load(), links_two = two.transport->stats(two.transport->loop_of_node(1)).links.load();
	std::printf("control: delivered %llu, duplicates %llu; host 1 Control links %llu rotated %llu; host 2 Control links %llu, node gone %llu\n",
				(unsigned long long)delivered.load(), (unsigned long long)duplicates.load(), (unsigned long long)links_one,
				(unsigned long long)one.transport->stats(kg).rotated, (unsigned long long)links_two, (unsigned long long)gone.load());
	check(c, delivered == 61 && duplicates == 0, "C5: each once");
	check(c, one.transport->stats(kg).rotated == 1 && links_one == 2 && links_two == 2, "C5: the Control link moved and was dialed again");
	check(c, one.total(&HostTransportStats::dropped) == 0 && two.total(&HostTransportStats::refused) == 0, "nothing dropped or refused");
	one.stop();
	two.stop();
}

void applied() {
	const char *c = "applied";
	Pair p;
	p.start();
	auto &one = p.one;
	std::promise<void> go;
	auto gate = go.get_future().share();
	const auto last = std::uint32_t(one.loops.size() - 1);  // a bulk loop
	one.post(last, [gate] { gate.wait(); });
	std::atomic<int> runs{0};
	std::atomic<std::thread::id> on{};
	one.transport->reload(context("one"), {.rotate = true, .applied = [&] {
		++runs;
		on = std::this_thread::get_id();
	}});
	std::this_thread::sleep_for(300ms);
	const int while_held = runs;
	go.set_value();
	const bool ran = until([&] { return runs.load() == 1; }, 5s);
	std::this_thread::sleep_for(200ms);
	std::printf("applied: %d runs while loop %u was held, %d after\n", while_held, last, runs.load());
	check(c, while_held == 0, "C8: a loop held by the test delays applied");
	check(c, ran && runs == 1 && on.load() == one.loops[0]->thread.get_id(), "C8: it runs once, on loop 0, after every loop's reload");
	auto plain = std::make_shared<std::atomic<int>>(0);
	one.transport->reload(context("one"), {.applied = [plain] { ++*plain; }});
	check(c, until([&] { return plain->load() == 1; }, 5s) && one.total(&HostTransportStats::rotated) == 0, "a plain reload runs applied and moves no link");
	one.stop();
	p.two.stop();
}
} // namespace

int main(int argc, char **argv) {
	if (argc != 3) {
		std::fprintf(stderr, "usage: %s <fixture dir> calls|peer-calls|drain-by|handshake|control|applied|redial|stream-caller|stream-server|stream-both\n", argv[0]);
		return 2;
	}
#ifndef SO_NOSIGPIPE
	std::signal(SIGPIPE, SIG_IGN);  // the host's duty where SO_NOSIGPIPE is missing (connection.h)
#endif
	fixture = argv[1];
	const std::string which = argv[2];
	watchdog(std::chrono::seconds(100));
	if (which == "calls")
		calls();
	else if (which == "peer-calls")
		peer_calls();
	else if (which == "drain-by")
		drain_by();
	else if (which == "handshake")
		handshake();
	else if (which == "control")
		control();
	else if (which == "applied")
		applied();
	else if (which == "redial")
		redial();
	else if (which == "stream-caller")
		stream("stream-caller", 1);
	else if (which == "stream-server")
		stream("stream-server", 2);
	else if (which == "stream-both")
		stream("stream-both", 3);
	else if (which == "stream-paced-caller")
		stream("stream-paced-caller", 1, true);
	else if (which == "stream-paced-server")
		stream("stream-paced-server", 2, true);
	else
		return 2;
	std::fflush(stdout);
	return ok ? 0 : 1;
}

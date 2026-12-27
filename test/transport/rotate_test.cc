// A rotating reload (HostTransport::reload with Reload::rotate; docs/mechanisms/rpc-lane.md,
// Rotation) over loopback with the TLS fixture, every loop on its own thread:
//   calls      C1, C2, C6: a call held across a rotate at host 1 is answered ok on the old link,
//              byte-equal; a call placed during the drain at each end is answered ok on the next
//              link while the held call still holds the old one; one placed after also ok; no call
//              ends connection_aborted, rotate_aborted 0, Links unverified 0, and each end
//              established Bulk twice (controls: queue-behind-drain, close-old-at-new)
//   peer-calls C3 (F2, F7): host 2's calls that crossed host 1's Drain are placed again on the
//              next link: all 16 ok, served once each, and four 1 MiB streamed echoes ok and
//              byte-equal, none not_processed, host 2 requeued some (controls: raced-requeued,
//              raced-streamed-requeued)
//   held-caller, held-server  A1, A2: a 64 MiB streamed echo held open across a rotation at its
//              caller or its server; 1 KiB echoes every 5 ms from each host to the other: every one
//              ok, none not_processed or timed_out at either host, the p99 of those placed from
//              the rotation to the stream's end within twice the p99 before it; the stream ends ok
//              on the old link, byte-equal, rotate_aborted 0 (controls: queue-behind-drain,
//              close-old-at-new)
//   groups-sender, groups-receiver  A3: one group's numbered Bulk data frames from host 1 to
//              host 2, sent across a rotation at the sender or the receiver while a held call
//              keeps the old link up, arrive each once and in order, none dropped or refused
//              (control: groups-follow-new)
//   groups-window  F3, A3: one group's full data window waits at host 2's held group loop from
//              the old link while host 1 rotates and sends a fresh window on the replacement:
//              overrun 0, every frame once and in order (control: arriving-kept)
//   drain-by   C7, A2: a call and a stream outliving the rotation's drain_by end
//              connection_aborted with rotate_aborted 2, at drain_by (control: rotate-drain-by-ignored)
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
#include <algorithm>
#include <csignal>
#include <cstring>
#include <set>
#include <array>  // DIAG
#include <map>  // DIAG
#ifdef __linux__  // DIAG
#include <fstream>
#include <sched.h>
#include <sys/syscall.h>
#include <unistd.h>
#endif

namespace {
bool ok = true;
void check(const char *which, bool value, const char *what) {
	std::printf("%s: %s: %s\n", which, what, value ? "ok" : "FAILED");
	ok &= value;
}
// The generator walks every byte of a 64 MiB stream into a private buffer, so TSan skips it; the
// transport's own bytes are compared with memcmp, which TSan checks as one range.
#define PLAIN __attribute__((noinline, no_sanitize("thread")))
char byte_at(std::uint64_t offset) { return char((offset * 2654435761u) >> 13); }
PLAIN std::string bytes_at(std::uint64_t offset, std::size_t n) {
	std::string s(n, '\0');
	for (std::size_t i = 0; i != n; ++i)
		s[i] = byte_at(offset + i);
	return s;
}
// How many of `bytes` differ from the generator's from `offset`.
std::uint64_t wrong_bytes(std::string_view bytes, std::uint64_t offset) {
	const auto expected = bytes_at(offset, bytes.size());
	if (!std::memcmp(bytes.data(), expected.data(), bytes.size()))
		return 0;
	std::uint64_t wrong = 0;
	for (std::size_t i = 0; i != bytes.size(); ++i)
		wrong += bytes[i] != expected[i];
	return wrong;
}

// One call as its caller sees it.
struct Seen {
	std::atomic<bool> done{false};
	std::atomic<int> ends{0};
	rpc::Status status;
	std::string body;
	steady::time_point finished, queued;  // DIAG queued
};
// Methods each host serves: 7 echoes its request at once; 10 echoes it once the test releases it.
constexpr rpc::MethodId echo = 7, held = 10;
struct Server {
	std::mutex mutex;
	std::vector<RpcCall> waiting;  // held calls read whole, not yet answered
	std::vector<std::string> requests;
	std::atomic<std::uint64_t> served{0}, read{0};
	std::vector<steady::time_point> arrivals;  // DIAG: each 1 KiB echo read whole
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
					if (method == echo && request->size() == 1024) {  // DIAG
						std::lock_guard hold(mutex);
						arrivals.push_back(steady::now());
					}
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
		seen->queued = steady::now();  // DIAG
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
std::uint64_t links_total(const Host &h, std::uint64_t LinkStats::*counter);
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
	check(c, until([&] { return during_one->done && during_two->done; }, 5s) && !h->done,
		  "C2: the calls placed during the drain, at each end, end while the held call still holds the old link");
	check(c, answered(*during_one, 4096) && answered(*during_two, 4096), "C2: they are answered ok, on the next link");
	p.at_two.release(two, 1);
	check(c, until([&] { return h->done.load(); }, 10s), "the held call ends");
	check(c, answered(*h, 64 << 10), "C1: the held call is answered ok on the old link, its body byte-equal");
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
			self->mismatched += wrong_bytes(bytes, self->received.load());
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
void peer_calls() {
	const char *c = "peer-calls";
	Pair p;
	std::shared_ptr<Stream> last_streamed;
	install_stream(*p.one.transport, last_streamed);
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
	// F7: 1 MiB streamed echoes, their Calls carrying the first 64 KiB, racing the Drain too.
	constexpr int S = 4;
	constexpr std::uint64_t total = 1 << 20;
	std::vector<std::shared_ptr<Stream>> streams;
	for (int i = 0; i != S; ++i) {
		auto s = std::make_shared<Stream>();
		two.at(1, [&] {
			auto &t = *two.transport;
			s->total = total;
			s->sent = rpc::chunk_bytes;
			*s->call = t.call(1, streamed, {.deadline = rpc::Clock::now() + 20s, .total = total}, bytes_at(0, rpc::chunk_bytes),
							  Stream::events(t, s));
			return 0;
		});
		streams.push_back(s);
	}
	std::this_thread::sleep_for(100ms);
	auto applied = std::make_shared<std::atomic<int>>(0);
	one.transport->reload(context("one"), {.rotate = true, .applied = [applied] { ++*applied; }});
	go.set_value();
	check(c, until([&] { return applied->load() == 1; }, 5s), "the rotate runs");
	check(c, until([&] { return std::all_of(calls.begin(), calls.end(), [](auto &s) { return s->done.load(); }); }, 10s), "host 2's calls end");
	check(c, until([&] { return std::all_of(streams.begin(), streams.end(), [](auto &s) { return s->done.load(); }); }, 10s),
		  "host 2's streamed calls end");
	p.at_two.release(two, 1);
	check(c, until([&] { return h->done.load(); }, 10s) && answered(*h, 1024), "the held call is answered ok");
	std::uint64_t answered_ok = 0, refused = 0, other = 0;
	for (auto &s : calls)
		(s->status.outcome == rpc::Outcome::ok ? answered_ok : s->status.outcome == rpc::Outcome::not_processed ? refused : other) += 1;
	const auto served = p.at_one.served.load();
	std::printf("peer-calls: of %d calls, %llu ok (host 1 served %llu), %llu not_processed, %llu other\n", K, (unsigned long long)answered_ok,
				(unsigned long long)served, (unsigned long long)refused, (unsigned long long)other);
	const auto requeued = two.lane(&LaneStats::requeued);
	std::printf("peer-calls: host 2 requeued %llu of %d calls\n", (unsigned long long)requeued, K + S);
	check(c, answered_ok == K && served == K && refused == 0 && other == 0, "C3: every call ends ok, served once, none not_processed");
	std::uint64_t streamed_ok = 0;
	for (auto &s : streams) {
		std::printf("peer-calls: a streamed call ended %d, %llu of %llu bytes back, %llu mismatched\n", int(s->status.outcome),
					(unsigned long long)s->received.load(), (unsigned long long)total, (unsigned long long)s->mismatched.load());
		streamed_ok += s->ends == 1 && s->status.outcome == rpc::Outcome::ok && s->received == total && !s->mismatched;
	}
	check(c, streamed_ok == S, "F7: every 1 MiB streamed call ends ok, its echo byte-equal, none not_processed");
	check(c, requeued > 0, "C3: some call crossed the Drain and was placed again");
	check(c, two.ended(rpc::Outcome::connection_aborted) == 0 && one.ended(rpc::Outcome::connection_aborted) == 0, "no call ends connection_aborted");
	one.stop();
	two.stop();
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
	const auto l1 = p.bulk_links(one, 2), l2 = p.bulk_links(two, 1);
	std::printf("%s: Bulk links host 1 %llu, host 2 %llu\n", c, (unsigned long long)l1, (unsigned long long)l2);
	// Both rotating: a replacement made before the later end's rotation moves too, once.
	const std::uint64_t most = rotating == 3 ? 3 : 2;
	check(c, l1 == l2 && l1 >= 2 && l1 <= most, "the old link closed and each end established the next");
	one.stop();
	two.stop();
}

void drain_by() {
	const char *c = "drain-by";
	Pair p;
	std::shared_ptr<Stream> served;
	install_stream(*p.two.transport, served);
	p.start();
	auto &one = p.one, &two = p.two;
	auto h = start_call(one, 2, held, 1024, 20s);
	check(c, until([&] { return p.at_two.held_count() == 1; }, 5s), "a call is held");
	auto s = std::make_shared<Stream>();  // a streamed request held at 1 MiB, never written further
	one.at(2, [&] {
		auto &t = *one.transport;
		s->total = 64 << 20;
		s->limit = 1 << 20;
		s->sent = 1024;
		*s->call = t.call(2, streamed, {.deadline = rpc::Clock::now() + 20s, .total = s->total}, bytes_at(0, 1024), Stream::events(t, s));
		s->pump(t);
		return 0;
	});
	check(c, until([&] { return two.at(1, [&] { return served ? served->received.load() : 0; }) == 1 << 20; }, 10s), "a stream is held");
	const auto at = steady::now();
	check(c, rotate(one, 300ms), "host 1 rotates with drain_by 300 ms");
	check(c, until([&] { return h->done && s->done; }, 10s), "the held call and the stream end");
	const auto took = std::chrono::duration_cast<std::chrono::milliseconds>(h->finished - at).count();
	const auto took_stream = std::chrono::duration_cast<std::chrono::milliseconds>(s->finished - at).count();
	std::printf("drain-by: the held call ended %lld ms after the rotate with outcome %d, the stream %lld ms with %d; rotate_aborted %llu\n",
				(long long)took, int(h->status.outcome), (long long)took_stream, int(s->status.outcome),
				(unsigned long long)one.total(&HostTransportStats::rotate_aborted));
	check(c, h->status.outcome == rpc::Outcome::connection_aborted && took >= 250 && took < 2000, "C7: the call ends connection_aborted at drain_by");
	check(c, s->status.outcome == rpc::Outcome::connection_aborted && took_stream >= 250 && took_stream < 2000,
		  "A2: the stream ends connection_aborted at drain_by");
	check(c, one.total(&HostTransportStats::rotate_aborted) == 2, "C7: rotate_aborted 2");
	auto after = start_call(one, 2, echo, 1024);
	check(c, until([&] { return after->done.load(); }, 10s) && answered(*after, 1024), "the next call is answered ok on a new link");
	one.stop();
	two.stop();
}

// Echoes of 1 KiB every 5 ms from `from` to `to` until stopped, each with its placing time.
struct Probes {
	struct Probe {
		steady::time_point placed;
		std::shared_ptr<Seen> seen;
	};
	std::vector<Probe> probes;
	std::atomic<bool> stop{false};
	std::thread thread;
	void start(Host &from, NodeId to) {
		thread = std::thread([this, &from, to] {
			while (!stop) {
				const auto placed = steady::now();
				probes.push_back({placed, start_call(from, to, echo, 1024, 5s)});
				std::this_thread::sleep_until(placed + 5ms);
			}
		});
	}
	void join() {
		stop = true;
		if (thread.joinable())
			thread.join();
	}
};
// The p99 in microseconds of the probes placed in [from, to).
double p99_us(const std::vector<const Probes *> &all, steady::time_point from, steady::time_point to, std::size_t &n) {
	std::vector<double> us;
	for (auto *p : all)
		for (auto &probe : p->probes)
			if (probe.placed >= from && probe.placed < to)
				us.push_back(std::chrono::duration<double, std::micro>(probe.seen->finished - probe.placed).count());
	n = us.size();
	if (us.empty())
		return 0;
	std::sort(us.begin(), us.end());
	return us[std::min(us.size() - 1, std::size_t(double(us.size()) * 0.99))];
}
// DIAG: per-thread scheduler counters, bulk-loop lag, per-echo legs (removed before landing).
namespace diag {
using ms_d = std::chrono::duration<double, std::milli>;
struct Sched {
	double exec_ms = 0, wait_ms = 0;
	long slices = 0, nonvoluntary = 0;
};
long tid_here() {
#ifdef __linux__
	return long(::syscall(SYS_gettid));
#else
	return 0;
#endif
}
Sched sched_of(long tid) {
	Sched s;
#ifdef __linux__
	std::ifstream st("/proc/self/task/" + std::to_string(tid) + "/schedstat");
	double exec = 0, wait = 0;
	st >> exec >> wait >> s.slices;
	s.exec_ms = exec / 1e6;
	s.wait_ms = wait / 1e6;
	std::ifstream status("/proc/self/task/" + std::to_string(tid) + "/status");
	for (std::string line; std::getline(status, line);)
		if (line.rfind("nonvoluntary_ctxt_switches:", 0) == 0)
			s.nonvoluntary = std::stol(line.substr(27));
#endif
	return s;
}
void pin(long tid, std::initializer_list<int> cpus_list, int from = -1, int to = -1) {
#ifdef __linux__
	cpu_set_t set;
	CPU_ZERO(&set);
	for (int c : cpus_list)
		CPU_SET(c, &set);
	for (int c = from; c >= 0 && c < to; ++c)
		CPU_SET(c, &set);
	if (::sched_setaffinity(pid_t(tid), sizeof set, &set) != 0)
		std::printf("diag: sched_setaffinity %ld failed\n", tid);
#endif
}
int cpus() {
#ifdef __linux__
	cpu_set_t set;
	CPU_ZERO(&set);
	::sched_getaffinity(0, sizeof set, &set);
	return CPU_COUNT(&set);
#else
	return int(std::thread::hardware_concurrency());
#endif
}
struct Lag {
	std::mutex mutex;
	std::vector<std::pair<steady::time_point, double>> samples;  // posted, ms until it ran
};
// Posts a no-op to each loop every 1 ms and records how long each waited to run.
struct Sampler {
	std::vector<Loop *> loops;
	std::vector<std::unique_ptr<Lag>> lags;
	std::atomic<bool> stop{false};
	std::thread thread;
	void start() {
		for (std::size_t i = 0; i != loops.size(); ++i)
			lags.push_back(std::make_unique<Lag>());
		thread = std::thread([this] {
			while (!stop) {
				const auto posted = steady::now();
				for (std::size_t i = 0; i != loops.size(); ++i)
					asio::post(loops[i]->io, [lag = lags[i].get(), posted] {
						const double ms = ms_d(steady::now() - posted).count();
						std::lock_guard hold(lag->mutex);
						lag->samples.emplace_back(posted, ms);
					});
				std::this_thread::sleep_until(posted + 1ms);
			}
		});
	}
	void join() {
		stop = true;
		if (thread.joinable())
			thread.join();
	}
};
double pct(std::vector<double> v, double q) {
	if (v.empty())
		return 0;
	std::sort(v.begin(), v.end());
	return v[std::min(v.size() - 1, std::size_t(double(v.size()) * q))];
}
} // namespace diag
// A1, A2: a 64 MiB streamed echo from host 1 held open across a rotation at `rotating` (1: its
// caller, 2: its server), with echoes from each host to the other every 5 ms throughout.
void held_stream(const char *c, NodeId rotating) {
	constexpr std::uint64_t total = 64 << 20, held_at = 2 << 20;
	constexpr auto by = 30s;
	Pair p;
	std::shared_ptr<Stream> served;
	install_stream(*p.two.transport, served);
	p.start();
	auto &one = p.one, &two = p.two;
	auto first = start_call(one, 2, echo, 1000);
	auto back = start_call(two, 1, echo, 1000);
	check(c, until([&] { return first->done && back->done; }, 10s) && answered(*first, 1000) && answered(*back, 1000), "first echoes link Bulk");
	const auto streaming = [&](std::uint64_t limit) {
		auto s = std::make_shared<Stream>();
		one.at(2, [&] {
			auto &t = *one.transport;
			s->total = total;
			s->limit = limit;
			s->sent = 1024;
			*s->call = t.call(2, streamed, {.deadline = rpc::Clock::now() + 60s, .total = total}, bytes_at(0, 1024), Stream::events(t, s));
			s->pump(t);
			return 0;
		});
		return s;
	};
	const auto read_to = [&] { return two.at(1, [&] { return served ? served->received.load() : 0; }); };
	// DIAG: thread ids, pinning, the bulk loops' lag sampler.
	const auto k1 = one.transport->bulk_loop_of_node(2), k2 = two.transport->bulk_loop_of_node(1);
	std::vector<long> tids;
	std::vector<std::string> tid_names;
	for (auto *h : {&one, &two})
		for (std::uint32_t k = 0; k != h->loops.size(); ++k) {
			tids.push_back(h->loops[k]->at([] { return diag::tid_here(); }));
			tid_names.push_back("h" + std::to_string(h->node) + (k == (h == &one ? k1 : k2) ? "bulk" : "loop" + std::to_string(k)));
		}
	const int n_cpus = diag::cpus();
	const bool pinned = std::getenv("ROTATE_DIAG_PIN") && n_cpus >= 4;
	std::printf("diag %s: cpus %d, pinned %d\n", c, n_cpus, int(pinned));
	if (pinned) {
		diag::pin(diag::tid_here(), {}, 2, n_cpus);  // main; probes and the sampler inherit it
		for (std::size_t i = 0; i != tids.size(); ++i)
			if (tid_names[i] == "h1bulk")
				diag::pin(tids[i], {0});
			else if (tid_names[i] == "h2bulk")
				diag::pin(tids[i], {1});
			else
				diag::pin(tids[i], {}, 2, n_cpus);
	}
	diag::Sampler sampler;
	sampler.loops = {one.loops[k1].get(), two.loops[k2].get()};
	sampler.start();
	const auto snap = [&] {
		std::vector<diag::Sched> v;
		for (auto t : tids)
			v.push_back(diag::sched_of(t));
		return v;
	};
	// Outside the rotation: a second idle, then a 64 MiB streamed echo at full speed.
	Probes from_one, from_two;
	from_one.start(one, 2);
	from_two.start(two, 1);
	std::this_thread::sleep_for(1s);
	const auto outside_from = steady::now();
	const auto sched_0 = snap();
	auto outside = streaming(total);
	check(c, until([&] { return outside->done.load(); }, by) && outside->status.outcome == rpc::Outcome::ok, "a 64 MiB stream outside the rotation ends ok");
	const auto outside_at = steady::now();
	const auto sched_1 = snap();
	std::printf("%s: the outside stream took %lld ms, answered %llu of %llu\n", c,
				(long long)std::chrono::duration_cast<std::chrono::milliseconds>(outside_at - outside_from).count(),
				(unsigned long long)outside->received.load(), (unsigned long long)total);
	// Across it: one held at 2 MiB, the rotation, a second idle, then the rest at full speed.
	auto s = streaming(held_at);
	check(c, until([&] { return read_to() == held_at; }, 10s), "host 2 reads the next stream's first 2 MiB; it is held there");
	const auto rotated_at = steady::now();
	check(c, rotate(rotating == 1 ? one : two, by), rotating == 1 ? "host 1, the stream's caller, rotates" : "host 2, the stream's server, rotates");
	std::this_thread::sleep_for(1s);
	const auto resumed_at = steady::now();
	const auto sched_2 = snap();
	const bool conn_log = std::getenv("DIAG_CONN");
	connection_diag::on = conn_log;
	one.at(2, [&] {
		s->limit = total;
		s->pump(*one.transport);
		return 0;
	});
	const bool ended = until([&] { return s->done.load(); }, by);
	const auto ended_at = steady::now();
	connection_diag::on = false;
	const auto sched_3 = snap();
	std::this_thread::sleep_for(200ms);
	from_one.join();
	from_two.join();
	sampler.join();
	const std::vector<const Probes *> all{&from_one, &from_two};
	const bool probes_done = until([&] {
		for (auto *p : all)
			for (auto &probe : p->probes)
				if (!probe.seen->done)
					return false;
		return true;
	}, 10s);
	std::size_t failed = 0, placed = 0;
	for (auto *p : all)
		for (auto &probe : p->probes)
			failed += !answered(*probe.seen, 1024), ++placed;
	std::size_t n_before = 0, n_during = 0;
	const auto before = p99_us(all, steady::time_point{}, outside_at, n_before), during = p99_us(all, rotated_at, ended_at, n_during);
	// The slowest probes of each window, with where in it each was placed.
	const auto slowest = [&](const char *name, steady::time_point from, steady::time_point to) {
		std::vector<std::pair<double, double>> slow;
		for (auto *p : all)
			for (auto &probe : p->probes)
				if (probe.placed >= from && probe.placed < to)
					slow.emplace_back(std::chrono::duration<double, std::micro>(probe.seen->finished - probe.placed).count(),
									  std::chrono::duration<double, std::milli>(probe.placed - from).count());
		std::sort(slow.rbegin(), slow.rend());
		std::printf("%s: slowest %s (us @ ms into it):", c, name);
		for (std::size_t i = 0; i != std::min<std::size_t>(slow.size(), 8); ++i)
			std::printf(" %.0f@%.0f", slow[i].first, slow[i].second);
		std::printf("\n");
	};
	slowest("outside", outside_from - 1s, outside_at);
	slowest("during", rotated_at, ended_at);
	{  // DIAG
		using diag::ms_d;
		struct W {
			const char *name;
			steady::time_point from, to;
			const std::vector<diag::Sched> *a, *b;
		};
		const W windows[] = {{"out-burst", outside_from, outside_at, &sched_0, &sched_1},
							 {"drain-idle", rotated_at, resumed_at, nullptr, nullptr},
							 {"drain-burst", resumed_at, ended_at, &sched_2, &sched_3}};
		const auto at_ms = [&](steady::time_point t) { return ms_d(t - outside_from).count(); };
		if (conn_log) {  // each connection's I/O around the slowest echo of the drain's burst
			steady::time_point P{}, F{};
			for (auto *pr : {&from_one, &from_two})
				for (auto &probe : pr->probes)
					if (probe.placed >= resumed_at && probe.placed < ended_at && probe.seen->finished - probe.placed > F - P)
						P = probe.placed, F = probe.seen->finished;
			std::lock_guard hold(connection_diag::mutex);
			const auto &ev = connection_diag::events;
			std::map<const void *, std::int64_t> bytes;
			std::map<const void *, int> ids;
			for (auto &e : ev) {
				if (e.kind == 'S' || e.kind == 'D')
					bytes[e.conn] += e.n;
				ids.emplace(e.conn, int(ids.size()));
			}
			const auto p_us = std::chrono::duration_cast<std::chrono::microseconds>(P.time_since_epoch()).count();
			const auto from_us = p_us - 30000, to_us = std::chrono::duration_cast<std::chrono::microseconds>(F.time_since_epoch()).count() + 5000;
			std::printf("diag %s: conn log: %zu events; slowest echo %.1f ms placed at %.0f ms since out-burst\n", c, ev.size(), ms_d(F - P).count(), at_ms(P));
			for (auto &[conn, id] : ids)
				for (auto &e : ev)
					if (e.conn == conn) {
						std::printf("diag %s: conn %d local %u remote %u: %lld bytes in the burst\n", c, id, e.local, e.remote, (long long)bytes[conn]);
						break;
					}
			std::map<std::pair<int, std::int64_t>, std::array<std::int64_t, 6>> buckets;  // big links: S, D bytes, r, w waits begun, idle begun
			for (auto &e : ev) {
				if (e.us < from_us || e.us >= to_us)
					continue;
				const int id = ids[e.conn];
				if (bytes[e.conn] < (4 << 20)) {
					std::printf("diag %s: ev c%d %c %+.3f n %lld q %lld\n", c, id, e.kind, double(e.us - p_us) / 1000, (long long)e.n, (long long)e.q);
					continue;
				}
				auto &b = buckets[{id, (e.us - from_us) / 2000}];
				b[0] += e.kind == 'S' ? e.n : 0;
				b[1] += e.kind == 'D' ? e.n : 0;
				b[2] += e.kind == 'r';
				b[3] += e.kind == 'w';
				b[4] += e.kind == 'i';
				b[5] += e.kind == 'Q';
			}
			for (auto &[key, b] : buckets)
				std::printf("diag %s: big c%d %+.0f ms: sent %lld read %lld, read waits %lld, write waits %lld, idles %lld, queued %lld\n", c, key.first,
							double(from_us - p_us) / 1000 + 2.0 * double(key.second), (long long)b[0], (long long)b[1], (long long)b[2], (long long)b[3], (long long)b[4],
							(long long)b[5]);
			connection_diag::events.clear();
		}
		std::printf("diag %s: out-burst %.0f ms, drain-burst %.0f ms\n", c, ms_d(outside_at - outside_from).count(), ms_d(ended_at - resumed_at).count());
		for (const auto &w : windows) {
			for (std::size_t i = 0; i != sampler.lags.size(); ++i) {
				std::vector<double> lag;
				std::lock_guard hold(sampler.lags[i]->mutex);
				for (auto &[t, ms] : sampler.lags[i]->samples)
					if (t >= w.from && t < w.to)
						lag.push_back(ms);
				std::printf("diag %s: %s lag h%zubulk: n %zu p50 %.2f p99 %.2f max %.2f ms\n", c, w.name, i + 1, lag.size(), diag::pct(lag, 0.5), diag::pct(lag, 0.99),
							diag::pct(lag, 1.0));
			}
			if (w.a)
				for (std::size_t i = 0; i != tids.size(); ++i) {
					const auto &x = (*w.a)[i], &y = (*w.b)[i];
					const double wall = ms_d(w.to - w.from).count();
					std::printf("diag %s: %s sched %s: exec %.1f ms (%.0f%%), runqueue wait %.1f ms (%.0f%%), slices %ld, nonvoluntary %ld\n", c, w.name,
								tid_names[i].c_str(), y.exec_ms - x.exec_ms, 100 * (y.exec_ms - x.exec_ms) / wall, y.wait_ms - x.wait_ms,
								100 * (y.wait_ms - x.wait_ms) / wall, y.slices - x.slices, y.nonvoluntary - x.nonvoluntary);
				}
			// Echo legs: caller loop (placed to queued), request (queued to served), answer (served to finished).
			for (auto [probes, server, dir] : {std::tuple{&from_one, &p.at_two, "1to2"}, std::tuple{&from_two, &p.at_one, "2to1"}}) {
				std::vector<steady::time_point> arrivals;
				{
					std::lock_guard hold(server->mutex);
					arrivals = server->arrivals;
				}
				if (arrivals.size() != probes->probes.size()) {
					std::printf("diag %s: %s %s: %zu probes, %zu arrivals: legs unmatched\n", c, w.name, dir, probes->probes.size(), arrivals.size());
					continue;
				}
				std::vector<double> loop, req, ans, all;
				std::vector<std::tuple<double, double, double, double, double>> slow;
				for (std::size_t i = 0; i != arrivals.size(); ++i) {
					const auto &pr = probes->probes[i];
					if (pr.placed < w.from || pr.placed >= w.to)
						continue;
					loop.push_back(ms_d(pr.seen->queued - pr.placed).count());
					req.push_back(ms_d(arrivals[i] - pr.seen->queued).count());
					ans.push_back(ms_d(pr.seen->finished - arrivals[i]).count());
					all.push_back(ms_d(pr.seen->finished - pr.placed).count());
					slow.emplace_back(all.back(), loop.back(), req.back(), ans.back(), at_ms(pr.placed));
				}
				std::printf("diag %s: %s %s legs (p50/p99 ms): n %zu caller-loop %.2f/%.2f request %.2f/%.2f answer %.2f/%.2f total %.2f/%.2f\n", c, w.name, dir,
							all.size(), diag::pct(loop, 0.5), diag::pct(loop, 0.99), diag::pct(req, 0.5), diag::pct(req, 0.99), diag::pct(ans, 0.5),
							diag::pct(ans, 0.99), diag::pct(all, 0.5), diag::pct(all, 0.99));
				std::sort(slow.rbegin(), slow.rend());
				std::printf("diag %s: %s %s slowest (total=loop+request+answer @ms since out-burst):", c, w.name, dir);
				for (std::size_t i = 0; i != std::min<std::size_t>(slow.size(), 5); ++i) {
					auto [t, l, r, a, at] = slow[i];
					std::printf(" %.1f=%.1f+%.1f+%.1f@%.0f", t, l, r, a, at);
				}
				std::printf("\n");
			}
		}
	}
	const auto mismatched = s->mismatched + two.at(1, [&] { return served->mismatched.load(); });
	std::printf("%s: %zu echoes, %zu not ok; p99 %.0f us outside the rotation (%zu), %.0f us from it to the stream's end (%zu); "
				"not_processed %llu %llu, timed_out %llu %llu, requeued %llu %llu\n",
				c, placed, failed, before, n_before, during, n_during, (unsigned long long)one.ended(rpc::Outcome::not_processed),
				(unsigned long long)two.ended(rpc::Outcome::not_processed), (unsigned long long)one.ended(rpc::Outcome::timed_out),
				(unsigned long long)two.ended(rpc::Outcome::timed_out), (unsigned long long)one.lane(&LaneStats::requeued),
				(unsigned long long)two.lane(&LaneStats::requeued));
	std::printf("%s: the stream ended %d: request %llu, answer %llu of %llu, mismatched %llu; rotate_aborted %llu %llu\n", c,
				ended ? int(s->status.outcome) : -1, (unsigned long long)read_to(), (unsigned long long)s->received.load(),
				(unsigned long long)total, (unsigned long long)mismatched, (unsigned long long)one.total(&HostTransportStats::rotate_aborted),
				(unsigned long long)two.total(&HostTransportStats::rotate_aborted));
	check(c, probes_done && failed == 0 && n_during > 100, "A1: every echo, before and during the drain, at each end, is answered ok");
	check(c, one.ended(rpc::Outcome::not_processed) == 0 && two.ended(rpc::Outcome::not_processed) == 0 &&
				 one.ended(rpc::Outcome::timed_out) == 0 && two.ended(rpc::Outcome::timed_out) == 0,
		  "A1: none ends not_processed or timed_out, at either host");
	check(c, during <= 2 * before, "A1: the p99 during the drain is within twice the p99 outside it");
	check(c, ended && s->ends == 1 && s->status.outcome == rpc::Outcome::ok && !s->failed && read_to() == total && s->received == total && !mismatched,
		  "A2: the held stream ends ok on the old link, byte-equal both ways");
	check(c, one.total(&HostTransportStats::rotate_aborted) == 0 && two.total(&HostTransportStats::rotate_aborted) == 0 &&
				 one.ended(rpc::Outcome::connection_aborted) == 0 && two.ended(rpc::Outcome::connection_aborted) == 0,
		  "A2: rotate_aborted 0, connection_aborted 0");
	check(c, until([&] { return p.bulk_links(one, 2) == 2 && p.bulk_links(two, 1) == 2; }, 5s), "each end established Bulk twice");
	one.stop();
	two.stop();
}

// A3: one group's Bulk data frames from host 1 to host 2, numbered, at most two in flight, across a
// rotation at `rotating` while a held call keeps the old link up, then after its release.
void groups(const char *c, NodeId rotating) {
	constexpr std::uint32_t frames = 600;
	Pair p;
	auto &one = p.one, &two = p.two;
	const GroupId g = groups_on(one.groups, 0, 1)[0];
	one.stores({g});
	two.stores({g});
	std::mutex mutex;
	std::vector<std::uint32_t> seen;
	std::atomic<std::uint32_t> delivered{0};
	for (std::uint32_t k = 0; k != two.groups; ++k)
		two.transport->on_deliver(k, [&](const Received &r) {
			if (r.route.group == g && is_transfer(r) && r.payload.size() >= 12) {
				std::uint32_t n;
				std::memcpy(&n, r.payload.data() + 8, 4);
				std::lock_guard lock(mutex);
				seen.push_back(n);
				++delivered;
			}
			return true;
		});
	p.start();
	auto first = start_call(one, 2, echo, 1000);
	check(c, until([&] { return first->done.load(); }, 10s) && answered(*first, 1000), "a first echo links Bulk");
	const auto at = one.transport->loop_of_group(g);
	const auto send = [&](std::uint32_t n) {
		std::string frame = "RFTXFR01" + std::string(4, '\0') + std::string(16 << 10, char(n));
		std::memcpy(frame.data() + 8, &n, 4);
		one.loops[at]->at([&] {
			send_transfer(*one.transport, at, g, 1, 2, 2, frame);
			return 0;
		});
	};
	std::shared_ptr<Seen> h;
	bool paced = true;
	for (std::uint32_t n = 0; n != frames && paced; ++n) {
		paced = until([&] { return delivered + 2 > n; }, 10s);
		send(n);
		if (n == frames / 3) {
			h = start_call(one, 2, held, 1024);
			check(c, until([&] { return p.at_two.held_count() == 1; }, 5s), "a call holds the old link");
			check(c, rotate(rotating == 1 ? one : two), rotating == 1 ? "host 1, the sender, rotates" : "host 2, the receiver, rotates");
			auto during = start_call(one, 2, echo, 1000);
			check(c, until([&] { return during->done.load(); }, 5s) && answered(*during, 1000) && !h->done, "a call goes on the next link meanwhile");
		}
		if (n == 2 * frames / 3)
			p.at_two.release(two, 1);
	}
	check(c, paced && until([&] { return delivered == frames; }, 10s), "every frame arrives");
	check(c, h && until([&] { return h->done.load(); }, 5s) && answered(*h, 1024), "the held call ends ok on the old link");
	bool ordered = true;
	{
		std::lock_guard lock(mutex);
		for (std::uint32_t i = 0; i != seen.size(); ++i)
			ordered &= seen[i] == i;
		ordered &= seen.size() == frames;
	}
	const auto dropped = one.total(&HostTransportStats::dropped), refused = two.total(&HostTransportStats::refused),
			   malformed = two.total(&HostTransportStats::malformed);
	std::printf("%s: %u of %u frames delivered; dropped %llu at host 1, refused %llu malformed %llu at host 2; Bulk links %llu %llu\n", c,
				delivered.load(), frames, (unsigned long long)dropped, (unsigned long long)refused, (unsigned long long)malformed,
				(unsigned long long)p.bulk_links(one, 2), (unsigned long long)p.bulk_links(two, 1));
	check(c, ordered, "A3: each frame arrives once, in order");
	check(c, dropped == 0 && refused == 0 && malformed == 0, "A3: none dropped or refused");
	check(c, p.bulk_links(one, 2) == 2 && p.bulk_links(two, 1) == 2, "both links were up at once, then the next carried the group");
	one.stop();
	two.stop();
}

// F3 (A3): one group's full data window waits at host 2 (its group loop held) from the old link
// when host 1 rotates; the old link ends and host 1 sends a fresh window on the replacement: each
// link keeps its own receive bound, so overrun 0, and every frame arrives once and in order once
// the loop goes on (control: arriving-kept).
void groups_window() {
	const char *c = "groups-window";
	constexpr std::size_t size = 16 << 10;
	const auto window = HostTransportOptions{}.window;
	const auto frames = std::uint32_t(2 * window / (size + 12) + 8);  // two windows, and some queued
	Pair p;
	auto &one = p.one, &two = p.two;
	const GroupId g = groups_on(one.groups, 1, 1)[0];  // off loop 0, which accepts the replacement
	one.stores({g});
	two.stores({g});
	std::mutex mutex;
	std::vector<std::uint32_t> seen;
	std::atomic<std::uint32_t> delivered{0};
	for (std::uint32_t k = 0; k != two.groups; ++k)
		two.transport->on_deliver(k, [&](const Received &r) {
			if (r.route.group == g && is_transfer(r) && r.payload.size() >= 12) {
				std::uint32_t n;
				std::memcpy(&n, r.payload.data() + 8, 4);
				std::lock_guard lock(mutex);
				seen.push_back(n);
				++delivered;
			}
			return true;
		});
	p.start();
	auto first = start_call(one, 2, echo, 1000);
	check(c, until([&] { return first->done.load(); }, 10s) && answered(*first, 1000), "a first echo links Bulk");
	std::promise<void> go;
	auto gate = go.get_future().share();
	two.post(two.transport->loop_of_group(g), [gate] { gate.wait(); });
	const auto at = one.transport->loop_of_group(g);
	for (std::uint32_t n = 0; n != frames; ++n) {
		std::string frame = "RFTXFR01" + std::string(4, '\0') + std::string(size, char(n));
		std::memcpy(frame.data() + 8, &n, 4);
		one.loops[at]->at([&] {
			send_transfer(*one.transport, at, g, 1, 2, 2, frame);
			return 0;
		});
	}
	const auto received = [&] { return two.total(&HostTransportStats::received); };
	const auto settled = [&](std::uint64_t floor) {
		for (auto last = received(); until([&] { return received() >= floor; }, 5s);) {
			std::this_thread::sleep_for(300ms);
			if (received() == last)
				return last;
			last = received();
		}
		return received();
	};
	const auto old_window = settled(window / (size + 64));
	check(c, rotate(one), "host 1, the sender, rotates with a window unread at host 2's group loop");
	const auto both = settled(old_window + window / (size + 64));
	const auto overrun = two.total(&HostTransportStats::overrun);
	std::printf("%s: window %llu; host 2 read %llu frames on the old link, %llu in all before its group loop went on; overrun %llu\n", c,
				(unsigned long long)window, (unsigned long long)old_window, (unsigned long long)both, (unsigned long long)overrun);
	check(c, both > old_window + window / (2 * size), "F3: a second window came on the replacement while the first waited");
	check(c, overrun == 0, "F3: each link's bound holds its own window: overrun 0");
	go.set_value();
	check(c, until([&] { return delivered == frames; }, 20s), "every frame arrives");
	bool ordered = true;
	{
		std::lock_guard lock(mutex);
		for (std::uint32_t i = 0; i != seen.size(); ++i)
			ordered &= seen[i] == i;
		ordered &= seen.size() == frames;
	}
	const auto dropped = one.total(&HostTransportStats::dropped), refused = two.total(&HostTransportStats::refused),
			   malformed = two.total(&HostTransportStats::malformed);
	std::printf("%s: %u of %u frames delivered; dropped %llu at host 1, refused %llu malformed %llu at host 2\n", c, delivered.load(), frames,
				(unsigned long long)dropped, (unsigned long long)refused, (unsigned long long)malformed);
	check(c, ordered && dropped == 0 && refused == 0 && malformed == 0, "A3: each frame arrives once, in order, none dropped or refused");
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
		std::fprintf(stderr, "usage: %s <fixture dir> calls|peer-calls|drain-by|held-caller|held-server|groups-sender|groups-receiver|groups-window|handshake|control|applied|redial|stream-*\n", argv[0]);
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
	else if (which == "held-caller")
		held_stream("held-caller", 1);
	else if (which == "held-server")
		held_stream("held-server", 2);
	else if (which == "groups-sender")
		groups("groups-sender", 1);
	else if (which == "groups-receiver")
		groups("groups-receiver", 2);
	else if (which == "groups-window")
		groups_window();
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

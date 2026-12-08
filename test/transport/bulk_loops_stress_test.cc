// Cross-loop stress of the host transport (docs/mechanisms/host-transport.md, Bulk loops): two
// hosts of L = 2 group loops and B = 2 bulk loops. Workers start calls and fetches both ways on
// the bulk loops, senders queue numbered group frames on both lanes and both kinds from the group
// loops, and each host removes and re-admits the other on its Control loop, all at once. Then a
// quiet phase checks liveness (a call ok, a burst of Bulk data past several windows delivered
// whole: no credit lost), and a last phase stops both hosts while everything still runs. Checks:
// every call and fetch ends exactly once, an ok echo and a fetch's bytes are exact, and each
// (group, lane, kind)'s frames arrive in strictly rising order. Run under TSan in CI.
//   consensus_transport_bulk_loops_stress_test <fixture dir> [rounds] [the churn's longest pause, us]
#include "rpc_hosts.h"
#include <csignal>
#include <random>

constexpr rpc::MethodId echo = 7;

std::string content(std::string_view name, std::size_t size) {
	std::string s;
	s.reserve(size);
	while (s.size() < size)
		s.append(name.substr(0, std::min(name.size(), size - s.size())));
	return s;
}
std::size_t size_of(std::string_view name) { return std::size_t(std::strtoull(std::string(name.substr(1)).c_str(), nullptr, 10)); }

struct Op {
	std::atomic<int> dones{0};
	std::atomic<bool> bad{false};
	bool fetch = false;
	std::string expect;
	std::string got;
	RpcCall call;
	std::atomic<int> outcome{-1};
};

struct Side {
	Host *host;
	NodeId peer;
	std::mutex mutex;
	std::vector<std::shared_ptr<Op>> ops;
	std::atomic<std::uint64_t> outcomes[rpc::outcomes] = {};
	std::atomic<std::uint64_t> fetch_ok{0}, fetch_err{0}, bad{0}, doubles{0};
	std::shared_ptr<Op> add(bool fetch) {
		auto op = std::make_shared<Op>();
		op->fetch = fetch;
		std::lock_guard hold(mutex);
		ops.push_back(op);
		return op;
	}
	std::size_t open() {
		std::lock_guard hold(mutex);
		std::size_t n = 0;
		for (auto &o : ops)
			n += o->dones == 0;
		return n;
	}
};

// Frames as delivered, by (group, lane, kind): the last sequence number seen, and disorder.
struct Seen {
	std::mutex mutex;
	std::map<std::tuple<GroupId, int, int>, std::uint64_t> last;
	std::map<std::tuple<GroupId, int, int>, std::uint64_t> count;
	std::uint64_t disorder = 0;
	void saw(const Received &r) {
		std::string_view p(r.payload);
		if (p.size() < 10)
			return;
		const auto seq = kronuz::journal::get64(p);
		const int lane = p[0], kind = p[1];
		std::lock_guard hold(mutex);
		auto key = std::tuple{r.route.group, lane, kind};
		auto &l = last[key];
		if (seq <= l) {
			++disorder;
			std::printf("DISORDER group %llu lane %d kind %d: %llu after %llu\n", (unsigned long long)r.route.group, lane, kind,
						(unsigned long long)seq, (unsigned long long)l);
		}
		l = std::max(l, seq);
		++count[key];
	}
	std::uint64_t at(GroupId g, int lane, int kind) {
		std::lock_guard hold(mutex);
		return last[{g, lane, kind}];
	}
};

void install_echo(HostTransport &t) {
	t.handle(echo, [&t](RpcCall c, const rpc::Incoming &) -> std::optional<rpc::Events> {
		auto got = std::make_shared<std::string>();
		auto sent = std::make_shared<std::size_t>(0);
		auto ready = std::make_shared<bool>(false);
		auto pump = [&t, c, got, sent, ready] {
			while (*ready && *sent < got->size()) {
				const auto n = std::min(t.sendable(c), got->size() - *sent);
				if (!n)
					return;
				t.write(c, got->substr(*sent, n), *sent + n == got->size());
				*sent += n;
			}
		};
		rpc::Events e;
		e.credit = pump;
		e.body = [&t, c, got, ready, pump](std::string_view bytes, bool end) {
			got->append(bytes);
			t.consume(c, bytes.size());
			if (!end)
				return;
			t.total(c, got->size());
			*ready = true;
			pump();
		};
		e.done = [](const rpc::Status &) {};
		return e;
	});
}

std::shared_ptr<Op> start_op(Side &s, std::mt19937 &rng, int kind = -1) {
	auto &h = *s.host;
	const bool fetch = kind < 0 ? rng() % 2 : kind == 1;
	auto op = s.add(fetch);
	const auto size = std::size_t(rng() % (fetch ? 300'000 : 3'000) + 1);
	const auto name = "f" + std::to_string(size) + "-" + std::to_string(rng() % 1000);
	if (fetch)
		op->expect = content(name, size);
	else
		op->expect = std::string(std::min<std::size_t>(size, 3000), char('a' + rng() % 26));
	const auto bulk = h.transport->bulk_loop_of_node(s.peer);
	h.post(bulk, [&s, &h, op, name] {
		if (op->fetch) {
			h.transport->fetch(s.peer, name, [&s, op](std::error_code e, std::optional<std::string> b) {
				if (op->dones++)
					++s.doubles;
				if (e) {
					++s.fetch_err;
				} else {
					++s.fetch_ok;
					if (!b || *b != op->expect)
						op->bad = true, ++s.bad, std::printf("BAD fetch bytes\n");
				}
			});
			return;
		}
		rpc::Events events;
		events.body = [&s, &h, op](std::string_view bytes, bool) {
			op->got.append(bytes);
			h.transport->consume(op->call, bytes.size());
		};
		events.done = [&s, op](const rpc::Status &st) {
			if (op->dones++)
				++s.doubles;
			op->outcome = int(st.outcome);
			++s.outcomes[std::size_t(st.outcome)];
			if (st.outcome == rpc::Outcome::ok && op->got != op->expect)
				op->bad = true, ++s.bad, std::printf("BAD echo bytes %zu of %zu\n", op->got.size(), op->expect.size());
		};
		const auto n = op->expect.size();
		op->call = h.transport->call(s.peer, echo, {.deadline = rpc::Clock::now() + 3s, .total = n}, op->expect, std::move(events));
	});
	return op;
}

struct Sender {
	Host *host;
	NodeId peer;
	std::vector<GroupId> groups;
	std::map<std::tuple<GroupId, int, int>, std::uint64_t> seq;  // on the sending thread only (posted in order)
	std::mutex mutex;
	// Queues one frame of (lane, kind) for each group, on the group's loop.
	void send(int lane, int kind, std::size_t size) {
		for (auto g : groups) {
			std::uint64_t n;
			{
				std::lock_guard hold(mutex);
				n = ++seq[{g, lane, kind}];
			}
			std::string p;
			kronuz::journal::put64(p, n);
			p.push_back(char(lane));
			p.push_back(char(kind));
			p.append(size, 'x');
			const auto at = host->transport->loop_of_group(g);
			const auto self = host->node, peer_ = peer;
			host->post(at, [h = host, at, g, self, peer_, lane, kind, p = std::move(p)] {
				h->transport->send(at, lane ? LinkLane::Bulk : LinkLane::Control, kind ? FrameKind::data : FrameKind::control,
								   {g, self, peer_}, peer_, p);
			});
		}
	}
	std::uint64_t last(GroupId g, int lane, int kind) {
		std::lock_guard hold(mutex);
		return seq[{g, lane, kind}];
	}
};

int main(int argc, char **argv) {
	if (argc < 2)
		return 2;
#ifndef SO_NOSIGPIPE
	std::signal(SIGPIPE, SIG_IGN);
#endif
	std::setvbuf(stdout, nullptr, _IOLBF, 0);  // what ran reaches the log of a run that is killed
	fixture = argv[1];
	const int rounds = argc > 2 ? std::atoi(argv[2]) : 300;
	const unsigned pause_us = argc > 3 ? unsigned(std::atoi(argv[3])) : 15'000;  // the churn's longest pause
	std::thread([] {
		std::this_thread::sleep_for(240s);
		std::printf("WATCHDOG: hung\n");
		std::fflush(stdout);
		std::_Exit(3);
	}).detach();
	constexpr std::uint32_t L = 2, B = 2;
	Host one(1, L, B), two(2, L, B);
	HostTransportOptions opt;
	opt.window = 128 << 10;
	opt.redial = 20ms;
	opt.rpc.fetch_deadline = 5s;
	opt.rpc.reader = bytes_reader([](std::string_view name) -> std::optional<std::string> { return content(name, size_of(name)); });
	one.open(addresses({&two}), opt);
	two.open(addresses({&one}), opt);
	install_echo(*one.transport);
	install_echo(*two.transport);
	const auto groups = std::vector<GroupId>{groups_on(L, 0, 1)[0], groups_on(L, 1, 1)[0]};
	one.stores(groups);
	two.stores(groups);
	Seen seen1, seen2;  // what host 1 and host 2 delivered
	for (std::uint32_t k = 0; k != L; ++k) {
		one.transport->on_deliver(k, [&](const Received &r) { return seen1.saw(r), true; });
		two.transport->on_deliver(k, [&](const Received &r) { return seen2.saw(r), true; });
	}
	one.start();
	two.start();
	Side s1{&one, 2}, s2{&two, 1};
	Sender f1{&one, 2, groups}, f2{&two, 1, groups};
	const auto address_of_two = addresses({&two}).at(2), address_of_one = addresses({&one}).at(1);

	std::atomic<bool> running{true}, churning{true};
	std::vector<std::thread> threads;
	auto workers = [&](int seed) {
		for (auto *s : {&s1, &s2})
			for (int w = 0; w != 2; ++w)
				threads.emplace_back([&, s, w, seed] {
					std::mt19937 rng(seed * 100 + w + int(s->peer) * 10);
					while (running) {
						if (s->open() < 24)
							start_op(*s, rng);
						std::this_thread::sleep_for(std::chrono::microseconds(rng() % 2000));
					}
				});
		for (auto *f : {&f1, &f2})
			threads.emplace_back([&, f, seed] {
				std::mt19937 rng(seed + int(f->peer));
				while (running) {
					f->send(int(rng() % 2), int(rng() % 2), rng() % 40'000);
					std::this_thread::sleep_for(std::chrono::microseconds(500 + rng() % 1500));
				}
			});
	};
	auto churn = [&](Host &h, NodeId peer, PeerAddress address, Fingerprint pin, int seed, int count) {
		std::mt19937 rng(seed);
		for (int i = 0; (count < 0 || i != count) && churning; ++i) {
			const auto mode = rng() % 4;
			if (mode == 0) {  // remove and admit in one turn of the Control loop
				h.control(peer, [&] { return h.transport->remove_node(peer), h.transport->admit_node(peer, address, pin), 0; });
			} else if (mode == 1) {  // remove, a pause, admit
				h.control(peer, [&] { return h.transport->remove_node(peer), 0; });
				std::this_thread::sleep_for(std::chrono::microseconds(rng() % 20'000));
				h.control(peer, [&] { return h.transport->admit_node(peer, address, pin), 0; });
			} else if (mode == 2) {  // admit again: its address moves (to the same address)
				h.control(peer, [&] { return h.transport->admit_node(peer, address, pin), 0; });
			} else {  // remove twice, then admit
				h.control(peer, [&] { return h.transport->remove_node(peer), h.transport->remove_node(peer), 0; });
				h.control(peer, [&] { return h.transport->admit_node(peer, address, pin), 0; });
			}
			std::this_thread::sleep_for(std::chrono::microseconds(rng() % pause_us));
		}
	};

	// Phase 1: churn with calls, fetches and group frames running both ways.
	const auto t0 = steady::now();
	workers(1);
	std::thread c2([&] { churn(two, 1, address_of_one, pin_of("one"), 7, rounds / 3); });
	churn(one, 2, address_of_two, pin_of("two"), 3, rounds);
	c2.join();
	running = false;
	for (auto &t : threads)
		t.join();
	threads.clear();
	const auto phase1 = ms_since(t0);

	// Phase 2: both admitted, nothing churning. A call each way ends ok, and a burst of Bulk data
	// past several windows from each group arrives whole and in order (no credit lost).
	one.control(2, [&] { return one.transport->admit_node(2, address_of_two, pin_of("two")), 0; });
	two.control(1, [&] { return two.transport->admit_node(1, address_of_one, pin_of("one")), 0; });
	bool live = true;
	for (auto *s : {&s1, &s2}) {
		bool ok = false;
		const auto start = steady::now();
		std::mt19937 rng(5);
		while (!ok && ms_since(start) < 20'000) {
			auto op = start_op(*s, rng, 0);
			until([&] { return op->dones > 0; }, 6s);
			ok = op->outcome == int(rpc::Outcome::ok);
		}
		std::printf("phase 2: a call or fetch to node %llu after the churn: %s in %llu ms\n", (unsigned long long)s->peer,
					ok ? "ok" : "NEVER", (unsigned long long)ms_since(start));
		live &= ok;
	}
	std::this_thread::sleep_for(1s);  // what the churn queued drains
	for (int i = 0; i != 64; ++i) {
		f1.send(1, 1, 30'000);
		f2.send(1, 1, 30'000);
	}
	bool credit = true;
	for (auto g : groups) {
		const auto want1 = f1.last(g, 1, 1), want2 = f2.last(g, 1, 1);
		const bool a = until([&] { return seen2.at(g, 1, 1) == want1; }, 15s);
		const bool b = until([&] { return seen1.at(g, 1, 1) == want2; }, 15s);
		std::printf("phase 2: group %llu: 64 x 30 KB of Bulk data (window 128 KiB): 1 to 2 last %llu of %llu %s, 2 to 1 last %llu of %llu %s\n",
					(unsigned long long)g, (unsigned long long)seen2.at(g, 1, 1), (unsigned long long)want1, a ? "ok" : "STALLED",
					(unsigned long long)seen1.at(g, 1, 1), (unsigned long long)want2, b ? "ok" : "STALLED");
		credit &= a && b;
	}

	// Phase 3: everything running again, churn included; each host stops while it runs.
	churning = true;
	running = true;
	workers(2);
	std::thread c1([&] { churn(one, 2, address_of_two, pin_of("two"), 11, -1); });
	std::this_thread::sleep_for(400ms);
	one.transport->stop();
	std::this_thread::sleep_for(150ms);
	two.transport->stop();
	std::this_thread::sleep_for(150ms);
	churning = false;
	c1.join();
	running = false;
	for (auto &t : threads)
		t.join();
	const bool ended = until([&] { return s1.open() == 0 && s2.open() == 0; }, 30s);
	std::this_thread::sleep_for(300ms);  // a second done would land here
	bool drained = true;
	for (auto *h : {&one, &two}) {
		for (std::uint32_t k = 0; k != h->loops.size(); ++k)
			drained &= until([&] { return h->loops[k]->at([&] { return h->transport->drained(k); }); }, 10s);
		for (auto &l : h->loops)
			l->join();
		h->running = false;
	}
	std::uint64_t never = 0, twice = 0;
	for (auto *s : {&s1, &s2}) {
		std::lock_guard hold(s->mutex);
		for (auto &o : s->ops) {
			never += o->dones == 0;
			twice += o->dones > 1;
		}
	}
	bool ok = live && credit && ended && drained && !never && !twice && !s1.bad && !s2.bad && !seen1.disorder && !seen2.disorder;
	for (auto *s : {&s1, &s2}) {
		std::printf("ops to node %llu: %zu; calls by outcome", (unsigned long long)s->peer, s->ops.size());
		for (std::size_t i = 0; i != rpc::outcomes; ++i)
			std::printf(" %zu:%llu", i, (unsigned long long)s->outcomes[i].load());
		std::printf("; fetches ok %llu, errors %llu; bad %llu\n", (unsigned long long)s->fetch_ok.load(),
					(unsigned long long)s->fetch_err.load(), (unsigned long long)s->bad.load());
	}
	std::uint64_t frames1 = 0, frames2 = 0;
	for (auto &[k, n] : seen1.count)
		frames1 += n;
	for (auto &[k, n] : seen2.count)
		frames2 += n;
	std::printf("frames delivered: at 1 %llu, at 2 %llu; disorder %llu, %llu; host 1 links %llu, host 2 links %llu\n",
				(unsigned long long)frames1, (unsigned long long)frames2, (unsigned long long)seen1.disorder,
				(unsigned long long)seen2.disorder, (unsigned long long)[&] {
					std::uint64_t n = 0;
					for (std::uint32_t k = 0; k != one.loops.size(); ++k)
						n += one.transport->link_stats(k).established;
					return n;
				}(),
				(unsigned long long)[&] {
					std::uint64_t n = 0;
					for (std::uint32_t k = 0; k != two.loops.size(); ++k)
						n += two.transport->link_stats(k).established;
					return n;
				}());
	std::printf("stress: phase 1 %llu ms (%d rounds); live %s, credit %s, all ended %s (never %llu, twice %llu), drained %s: %s\n",
				(unsigned long long)phase1, rounds, live ? "yes" : "NO", credit ? "yes" : "NO", ended ? "yes" : "NO",
				(unsigned long long)never, (unsigned long long)twice, drained ? "yes" : "NO", ok ? "PASS" : "FAIL");
	return ok ? 0 : 1;
}

// Links over loopback with the TLS fixture: a dial and its frames, simultaneous dials settled
// to one connection before any frame (T6), a draining link that does not count, a name's lookup
// through the late deadline, two hosts on two loops (run under TSan), a given-up dial released,
// and a flood of idle connections that cannot lock a real dialer out (security review S2, N1),
// nor, from an address no route names, evict a peer's handshake (round 2, N9); crossed dials
// settle to one link at both ends, with none aborted, in every row of crossing-dials.md.
//   consensus_transport_links_test <fixture dir> [case]
#include "consensus/transport/links.h"
#include <asio/io_context.hpp>
#include <asio/post.hpp>
#include <atomic>
#include <condition_variable>
#include <mutex>
#include <cassert>
#include <deque>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <openssl/pem.h>
#include <thread>

using namespace kronuz::consensus::transport;
using namespace std::chrono_literals;
using kronuz::consensus::NodeId;
using tcp = asio::ip::tcp;

namespace {
std::filesystem::path fixture;

Fingerprint pin_of(const std::string &name) {
	std::unique_ptr<BIO, decltype(&BIO_free)> input(BIO_new_file((fixture / (name + ".pem")).c_str(), "r"), BIO_free);
	std::unique_ptr<X509, decltype(&X509_free)> leaf(PEM_read_bio_X509(input.get(), nullptr, nullptr, nullptr), X509_free);
	assert(leaf);
	return key_pin(leaf.get());
}
std::shared_ptr<asio::ssl::context> context(const std::string &name) {
	auto c = std::make_shared<asio::ssl::context>(asio::ssl::context::tls);
	reactor::tls::configure(*c, {(fixture / (name + ".pem")).string(), (fixture / (name + ".key")).string(),
								 (fixture / "ca.pem").string()},
							reactor::tls::Role::Peer);
	return c;
}
kronuz::consensus::Identity cluster() {
	kronuz::consensus::Identity r{};
	r.fill('K');
	return r;
}
const char *names[] = {"", "one", "two"};

struct Loop {
	asio::io_context io;
	task::asio_scheduler scheduler{io.get_executor()};
	task::scheduler_ref ref() { return task::scheduler_ref::of(scheduler); }
	template <class P> bool until(P done, std::chrono::milliseconds limit = 10s) {
		const auto stop = std::chrono::steady_clock::now() + limit;
		while (!done()) {
			if (std::chrono::steady_clock::now() >= stop)
				return false;
			io.restart();
			io.run_for(5ms);
		}
		return true;
	}
	template <class F> void call(F f) {
		bool done = false;
		asio::post(io, [&] {
			f();
			done = true;
		});
		assert(until([&] { return done; }));
	}
	~Loop() {
		io.stop();
		scheduler.close();
		scheduler.destroy_roots();
	}
};

// One host: its listener and its Links, on `loop`.
struct Host {
	NodeId node;
	Loop &loop;
	tcp::acceptor acceptor;
	std::unique_ptr<Links> links;
	std::atomic<std::size_t> frames{0};
	std::vector<std::string> received;
	std::optional<tcp::acceptor> v6;  // a second listener, on ::1
	Host(NodeId n, Loop &l) : node(n), loop(l), acceptor(l.io, tcp::endpoint(asio::ip::address_v4::loopback(), 0)) {}
	std::uint16_t port() const { return acceptor.local_endpoint().port(); }
	std::uint16_t port6() const { return v6->local_endpoint().port(); }
	void open(const std::map<NodeId, PeerAddress> &addresses, LinkOptions options = {}) {
		auto tls = context(names[node]);
		std::map<NodeId, Fingerprint> pins{{1, pin_of("one")}, {2, pin_of("two")}};
		links = std::make_unique<Links>(loop.io.get_executor(), loop.ref(), tls, NodePins(node, pins, tls->native_handle()),
										cluster(), addresses, options);
		links->on_frame = [this](const Link &, std::string_view f) {
			if (frames++ < 16)
				received.emplace_back(f);
		};
		task::spawn(loop.ref(), links->serve(acceptor));
		if (v6)
			task::spawn(loop.ref(), links->serve(*v6));
	}
	void stop() {
		loop.call([&] {
			asio::error_code ignored;
			acceptor.close(ignored);  // Links closes only the last acceptor it serves
			if (v6)
				v6->close(ignored);
			links->stop();
		});
		assert(loop.until([&] { return links->drained(); }));
	}
};
std::map<NodeId, PeerAddress> to(const Host &peer) { return {{peer.node, {"127.0.0.1", peer.port()}}}; }

// The same link seen from both ends: one connection, dialed by `dialer`.
void same_link(Host &a, Host &b, LinkLane lane, NodeId dialer) {
	const Link *x = a.links->find(b.node, lane), *y = b.links->find(a.node, lane);
	assert(x && y);
	assert(x->local.connection == y->remote.connection && x->remote.connection == y->local.connection);
	assert(x->dialed == (a.node == dialer) && y->dialed == (b.node == dialer));
}

template <class T> struct Result {
	std::optional<T> value;
	void spawn(Loop &loop, task::task<T> t) {
		task::spawn(loop.ref(), std::move(t), [this](std::exception_ptr e, std::optional<T> v) {
			assert(!e);
			value = std::move(v);
		});
	}
};

void dial() {
	Loop loop;
	Host one(1, loop), two(2, loop);
	one.open(to(two));
	two.open(to(one));
	Result<bool> dialed;
	dialed.spawn(loop, one.links->dial(2, LinkLane::Control));
	assert(loop.until([&] { return dialed.value.has_value(); }));
	assert(*dialed.value && one.links->stats().established == 1 && two.links->stats().established == 1);
	same_link(one, two, LinkLane::Control, 1);
	assert(one.links->find(2, LinkLane::Control)->rpc == 1 && !one.links->find(2, LinkLane::Bulk));
	loop.call([&] {
		one.links->find(2, LinkLane::Control)->connection->send("ping");
		two.links->find(1, LinkLane::Control)->connection->send("pong");
	});
	assert(loop.until([&] { return one.frames == 1 && two.frames == 1; }));
	assert(two.received[0] == "ping" && one.received[0] == "pong");
	// A second dial of the lane finds the link and does nothing.
	Result<bool> again;
	again.spawn(loop, one.links->dial(2, LinkLane::Control));
	assert(loop.until([&] { return again.value.has_value(); }) && !*again.value);
	assert(one.links->stats().established == 1);
	one.stop();
	two.stop();
	std::printf("dial: node 1 dialed node 2, one link, frames both ways\n");
}

// T6: both nodes dial each other and both hellos are out before either end decides. The dial
// of the lower node wins at both ends, before any frame; the other is refused.
void simultaneous() {
	Loop loop;
	Host one(1, loop), two(2, loop);
	one.open(to(two));
	two.open(to(one));
	Result<std::shared_ptr<Connection>> c1, c2;
	c1.spawn(loop, one.links->connect(2, LinkLane::Control));
	c2.spawn(loop, two.links->connect(1, LinkLane::Control));
	assert(loop.until([&] { return c1.value && c2.value; }));
	assert(*c1.value && *c2.value);
	Result<bool> o1, o2;
	loop.call([&] {  // in one loop turn: both hellos count before either is read
		o1.spawn(loop, one.links->offer(2, LinkLane::Control, *c1.value));
		o2.spawn(loop, two.links->offer(1, LinkLane::Control, *c2.value));
	});
	assert(loop.until([&] { return o1.value && o2.value; }));
	std::printf("simultaneous: node 1's dial %s, node 2's %s; refused %llu and %llu\n", *o1.value ? "won" : "lost",
				*o2.value ? "won" : "lost", (unsigned long long)one.links->stats().refused,
				(unsigned long long)two.links->stats().refused);
	assert(*o1.value && !*o2.value);
	same_link(one, two, LinkLane::Control, 1);
	assert(one.links->stats().established == 1 && two.links->stats().established == 1);
	assert(one.links->stats().refused == 1 && two.links->stats().refused == 1);
	loop.call([&] { two.links->find(1, LinkLane::Control)->connection->send("after"); });
	assert(loop.until([&] { return one.frames == 1; }) && one.received[0] == "after");
	one.stop();
	two.stop();
}

// A draining link does not count: node 2 drains its link to node 1 and dials again at once;
// both ends take the new link while the old one finishes closing.
void draining() {
	Loop loop;
	Host one(1, loop), two(2, loop);
	one.open(to(two));
	two.open(to(one));
	Result<bool> first;
	first.spawn(loop, one.links->dial(2, LinkLane::Bulk));
	assert(loop.until([&] { return first.value.has_value(); }) && *first.value);
	std::size_t ended = 0;
	one.links->on_ended = [&](const Link &) { ++ended; };
	Result<bool> second;
	loop.call([&] {
		two.links->find(1, LinkLane::Bulk)->connection->send("last on the old link");
		two.links->retire(1, LinkLane::Bulk);
		assert(!two.links->find(1, LinkLane::Bulk));
		second.spawn(loop, two.links->dial(1, LinkLane::Bulk));
	});
	assert(loop.until([&] { return second.value.has_value() && ended == 1; }));
	std::printf("draining: the new dial %s; the old link ended at node 1: %zu\n", *second.value ? "won" : "lost", ended);
	assert(*second.value && one.received.size() == 1 && one.received[0] == "last on the old link");
	same_link(one, two, LinkLane::Bulk, 2);
	assert(one.links->stats().established == 2 && two.links->stats().established == 2);
	one.stop();
	two.stop();
}

// A name dials once its lookup answers, woken by the answer; a lookup that never answers in
// time fails the dial at resolve_deadline, the late deadline's rule.
void lookup() {
	Loop loop;
	Host one(1, loop), two(2, loop);
	LinkOptions options;
	options.resolve_deadline = 1000ms;
	// The slow lookup's thread outlives this case (abandoned, it ends on its own): it captures nothing.
	options.resolver = [](const std::string &host) {
		std::this_thread::sleep_for(host == "slow.test" ? 3000ms : 100ms);
		return std::vector<asio::ip::address>{asio::ip::address_v4::loopback()};
	};
	one.open({{2, {"two.test", two.port()}}}, options);
	two.open(to(one));
	auto start = std::chrono::steady_clock::now();
	Result<bool> dialed;
	dialed.spawn(loop, one.links->dial(2, LinkLane::Control));
	assert(loop.until([&] { return dialed.value.has_value(); }));
	auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - start).count();
	std::printf("lookup: answered in ~100 ms, dialed in %lld ms\n", (long long)ms);
	// Woken by the answer, not the 1 s deadline: no lookup timeout (the bound in ms is printed;
	// a runner that stops the process stretches it, D100).
	assert(*dialed.value && ms >= 95 && one.links->stats().lookups == 1);
	assert(one.links->stats().lookup_timeouts == 0);
	one.stop();
	two.stop();

	Loop slow_loop;
	Host three(1, slow_loop), four(2, slow_loop);
	options.resolve_deadline = 200ms;
	three.open({{2, {"slow.test", four.port()}}}, options);
	four.open(to(three));
	start = std::chrono::steady_clock::now();
	Result<bool> slow;
	slow.spawn(slow_loop, three.links->dial(2, LinkLane::Control));
	assert(slow_loop.until([&] { return slow.value.has_value(); }));
	ms = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - start).count();
	std::printf("lookup: a 3 s resolver failed the dial in %lld ms, lookup_timeouts %llu\n", (long long)ms,
				(unsigned long long)three.links->stats().lookup_timeouts);
	assert(!*slow.value && ms >= 195 && three.links->stats().lookup_timeouts == 1);
	three.stop();  // abandons the lookup; its thread ends on its own
	four.stop();
}

// Two hosts on two loop threads dial each other on both lanes at once and exchange frames.
void threads() {
	Loop l1, l2;
	Host one(1, l1), two(2, l2);
	one.open(to(two));
	two.open(to(one));
	std::atomic<bool> stop{false};
	auto spin = [&](Loop &l) {
		while (!stop) {
			l.io.restart();
			l.io.run_for(5ms);
		}
	};
	std::thread t1(spin, std::ref(l1)), t2(spin, std::ref(l2));
	std::atomic<int> dials{0};
	auto start_dials = [&](Host &h, NodeId peer) {
		asio::post(h.loop.io, [&h, peer, &dials] {
			for (auto lane : {LinkLane::Control, LinkLane::Bulk})
				task::spawn(h.loop.ref(), h.links->dial(peer, lane), [&dials](std::exception_ptr, std::optional<bool>) { ++dials; });
		});
	};
	start_dials(one, 2);
	start_dials(two, 1);
	auto wait = [](auto done) {
		for (int i = 0; i != 1000 && !done(); ++i)
			std::this_thread::sleep_for(10ms);
		return done();
	};
	assert(wait([&] { return dials == 4; }));
	// Each host sends 1,000 frames on each lane's link, from its own loop.
	std::atomic<int> sent{0};
	for (Host *h : {&one, &two}) {
		const NodeId peer = h->node == 1 ? 2 : 1;
		asio::post(h->loop.io, [h, peer, &sent] {
			for (auto lane : {LinkLane::Control, LinkLane::Bulk}) {
				auto *link = h->links->find(peer, lane);
				assert(link);
				for (int i = 0; i != 1000; ++i)
					link->connection->send("frame " + std::to_string(i));
			}
			++sent;
		});
	}
	assert(wait([&] { return sent == 2 && one.frames == 2000 && two.frames == 2000; }));
	std::atomic<int> stopped{0};
	for (Host *h : {&one, &two})
		asio::post(h->loop.io, [h, &stopped] {
			h->links->stop();
			++stopped;
		});
	assert(wait([&] { return stopped == 2; }));
	std::atomic<bool> drained{false};
	assert(wait([&] {
		bool d1 = false, d2 = false;
		std::atomic<int> asked{0};
		asio::post(l1.io, [&] { d1 = one.links->drained(); ++asked; });
		asio::post(l2.io, [&] { d2 = two.links->drained(); ++asked; });
		while (asked != 2)
			std::this_thread::yield();
		return d1 && d2;
	}));
	stop = true;
	t1.join();
	t2.join();
	std::printf("threads: two loops, both lanes dialed both ways, 2,000 frames each way\n");
	(void)drained;
}

// S2: node 1's dial finishes TLS, then node 2's own dial establishes the lane, so node 1's
// offer gives up quietly. The given-up connection is aborted and released, not kept to stop().
void abandoned_dial() {
	Loop loop;
	Host one(1, loop), two(2, loop);
	one.open(to(two));
	two.open(to(one));
	Result<std::shared_ptr<Connection>> c1;
	c1.spawn(loop, one.links->connect(2, LinkLane::Control));
	assert(loop.until([&] { return c1.value.has_value(); }) && *c1.value);
	Result<bool> two_dialed;
	two_dialed.spawn(loop, two.links->dial(1, LinkLane::Control));
	assert(loop.until([&] { return two_dialed.value.has_value(); }) && *two_dialed.value);
	std::weak_ptr<Connection> weak = *c1.value;
	Result<bool> offered;
	offered.spawn(loop, one.links->offer(2, LinkLane::Control, std::move(*c1.value)));
	c1.value.reset();
	assert(loop.until([&] { return offered.value.has_value(); }));
	const bool released = loop.until([&] { return weak.expired(); }, 1s);
	std::printf("abandoned_dial: offer %s, abandoned %llu, the given-up connection %s\n", *offered.value ? "won" : "gave up",
				(unsigned long long)one.links->stats().abandoned, released ? "released" : "still held");
	assert(!*offered.value && one.links->stats().abandoned == 1 && released);
	assert(one.links->find(2, LinkLane::Control) && !one.links->find(2, LinkLane::Control)->dialed);
	one.stop();
	two.stop();
}

// N1: 16 idle connections that never start TLS, all from 127.0.0.1 as the real dialer is.
// With the default per-source cap they keep 2 slots; with the cap lifted above the pool's
// size they fill it, and a full pool drops its oldest. Either way node 1's dial still links.
void flood() {
	for (const bool per_source : {true, false}) {
		Loop loop;
		Host one(1, loop), two(2, loop);
		LinkOptions options;
		if (!per_source)
			options.handshakes_per_source = options.handshakes + 1;
		one.open(to(two));
		two.open(to(one), options);
		std::vector<tcp::socket> idle;
		for (int i = 0; i != 16; ++i) {
			idle.emplace_back(loop.io);
			idle.back().connect(tcp::endpoint(asio::ip::address_v4::loopback(), two.port()));
		}
		const auto kept = per_source ? options.handshakes_per_source : options.handshakes;
		const bool settled = loop.until([&] { return two.links->stats().evicted == 16 - kept; }, 5s);
		std::printf("flood: %s, 16 idle connections, %llu evicted\n", per_source ? "per-source cap 2" : "pool of 4 only",
					(unsigned long long)two.links->stats().evicted);
		assert(settled);
		Result<bool> dialed;
		dialed.spawn(loop, one.links->dial(2, LinkLane::Control));
		assert(loop.until([&] { return dialed.value.has_value(); }));
		std::printf("flood: node 1's dial %s with the idle connections still open\n", *dialed.value ? "linked" : "failed");
		assert(*dialed.value && two.links->stats().established == 1 && two.links->stats().rejected == 0);
		same_link(one, two, LinkLane::Control, 1);
		one.stop();
		two.stop();
	}
}

// N9: node 1 is configured at ::1 and dials from it; 127.0.0.1 is an address no route names, and
// its per-source cap is lifted so one address fills the pool of 4. A pending handshake from ::1
// (a socket that never starts TLS) outlives 16 unknown arrivals; then, while a thread opens
// connections from 127.0.0.1 as fast as it can, node 1's dials of both lanes link.
bool open_socket(tcp::socket &s) {
	char c;
	const auto n = ::recv(s.native_handle(), &c, 1, MSG_DONTWAIT | MSG_PEEK);
	return n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK);
}
void churn() {
	Loop loop;
	Host one(1, loop), two(2, loop);
	one.v6.emplace(loop.io, tcp::endpoint(asio::ip::address_v6::loopback(), 0));
	two.v6.emplace(loop.io, tcp::endpoint(asio::ip::address_v6::loopback(), 0));
	LinkOptions options;
	options.handshakes_per_source = options.handshakes + 1;
	one.open({{2, {"::1", two.port6()}}});
	two.open({{1, {"::1", one.port6()}}}, options);
	tcp::socket pending(loop.io);
	pending.connect(tcp::endpoint(asio::ip::address_v6::loopback(), two.port6()));
	loop.until([] { return false; }, 200ms);  // node 2 accepts it first: the pool's oldest
	std::vector<tcp::socket> idle;
	for (int i = 0; i != 16; ++i) {
		idle.emplace_back(loop.io);
		idle.back().connect(tcp::endpoint(asio::ip::address_v4::loopback(), two.port()));
	}
	const bool settled = loop.until([&] { return two.links->stats().evicted == 16 - 3; }, 5s);
	loop.until([] { return false; }, 100ms);
	const bool kept = open_socket(pending);
	std::printf("churn: 16 connections from 127.0.0.1, %llu evicted; the pending one from ::1 %s\n",
				(unsigned long long)two.links->stats().evicted, kept ? "kept" : "EVICTED");
	assert(settled && kept);
	idle.clear();
	pending.close();

	std::atomic<bool> stop{false};
	std::atomic<std::uint64_t> opened{0};
	std::thread flood([&] {
		asio::io_context io;
		while (!stop) {
			tcp::socket s(io);
			asio::error_code error;
			s.connect(tcp::endpoint(asio::ip::address_v4::loopback(), two.port()), error);
			opened += !error;
		}
	});
	const auto begun = std::chrono::steady_clock::now();
	Result<bool> control, bulk;
	control.spawn(loop, one.links->dial(2, LinkLane::Control));
	bulk.spawn(loop, one.links->dial(2, LinkLane::Bulk));
	loop.until([&] { return control.value.has_value() && bulk.value.has_value(); }, 15s);
	const auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - begun).count();
	stop = true;
	flood.join();
	const bool linked = control.value && *control.value && bulk.value && *bulk.value;
	std::printf("churn: %llu connections from 127.0.0.1 in %lld ms (%llu/s); node 1's dials from ::1 %s\n", (unsigned long long)opened,
				(long long)ms, (unsigned long long)(ms ? opened * 1000 / std::uint64_t(ms) : 0), linked ? "linked" : "FAILED");
	assert(linked);
	one.stop();
	two.stop();
}

// N5 (transport-connection review): a lookup's thread outlives its Links. The resolver blocks on
// a gate until Links, its hosts and their io_context are destroyed; released, its answer finds
// nothing to deliver to (run under ASan: no use after free).
void resolver_outlives() {
	struct Gate {
		std::mutex mutex;
		std::condition_variable cv;
		bool open = false, entered = false, returned = false;
	};
	auto gate = std::make_shared<Gate>();
	{
		Loop loop;
		Host one(1, loop), two(2, loop);
		LinkOptions options;
		options.resolve_deadline = 100ms;
		options.resolver = [gate](const std::string &) {
			std::unique_lock hold(gate->mutex);
			gate->entered = true;
			gate->cv.notify_all();
			gate->cv.wait(hold, [&] { return gate->open; });
			gate->returned = true;
			gate->cv.notify_all();
			return std::vector<asio::ip::address>{asio::ip::address_v4::loopback()};
		};
		one.open({{2, {"gate.test", two.port()}}}, options);
		two.open(to(one));
		Result<bool> dialed;
		dialed.spawn(loop, one.links->dial(2, LinkLane::Control));
		assert(loop.until([&] { return dialed.value.has_value(); }));
		std::unique_lock hold(gate->mutex);
		assert(gate->entered && !*dialed.value);
		hold.unlock();
		one.stop();
		two.stop();
		one.links.reset();
		two.links.reset();
	}
	std::unique_lock hold(gate->mutex);
	gate->open = true;
	gate->cv.notify_all();
	const bool returned = gate->cv.wait_for(hold, 5s, [&] { return gate->returned; });
	hold.unlock();
	std::this_thread::sleep_for(200ms);  // the answer's delivery runs after the resolver returns
	std::printf("resolver_outlives: the lookup's thread returned %s after Links and its loop were gone\n", returned ? "and ended" : "NEVER");
	assert(returned);
}

// A boot whose 16 bytes are all `c`; '\0' is none.
kronuz::consensus::Identity boot(char c) {
	kronuz::consensus::Identity id{};
	id.fill(c);
	return id;
}
// A host's boot check, on its loop: refuses the boots in `refused` with `code`, appends each
// checked hello's boot to `log`, and holds the first check of boot `hold` until `released`.
struct BootCheck {
	static constexpr std::uint32_t code = 7;
	std::string refused, log;
	char hold = 1;  // no boot's
	bool holding = false, released = false;
	std::vector<std::uint32_t> heard;  // this host's dials' refusals, by reason
	LinkOptions options(char own) {
		LinkOptions o;
		o.boot = boot(own);
		o.check_boot = [this](const NodeHello &peer, task::scheduler_ref loop) -> task::task<std::uint32_t> {
			const char b = peer.boot[0];
			log += b;
			if (b == hold && !holding) {
				holding = true;
				while (!released) {
					late_deadline wait(loop, 5ms);
					co_await wait.wait();
				}
			}
			co_return refused.find(b) != std::string::npos ? code : 0;
		};
		o.boot_refused = [this](NodeId, std::uint32_t reason) { heard.push_back(reason); };
		return o;
	}
};
// Node 1 (`one`) and copies of node 2, each its own process and boot, on one loop. Node 1 logs
// the boot each link it ends had and each frame's link's boot.
struct Copies {
	BootCheck check;
	std::deque<BootCheck> checks;  // each copy's, in the order of `twos`
	std::string ended, framed;
	Loop loop;
	Host one{1, loop};
	std::deque<Host> twos;
	// Node 1 dials node 2 at `dials`, if any.
	void open(Host *dials = nullptr) {
		one.open(dials ? to(*dials) : std::map<NodeId, PeerAddress>{}, check.options('a'));
		one.links->on_ended = [this](const Link &l) { ended += l.remote.boot[0]; };
		one.links->on_frame = [this](const Link &l, std::string_view) { framed += l.remote.boot[0]; };
	}
	Host &copy(char b) {
		auto &h = twos.emplace_back(2, loop);
		h.open(to(one), checks.emplace_back().options(b));
		return h;
	}
	BootCheck &check_of(const Host &h) {
		for (std::size_t i = 0; i != twos.size(); ++i)
			if (&twos[i] == &h)
				return checks[i];
		std::abort();
	}
	// Node 1 ended `h`'s link, and so did `h`.
	bool ended_at_both(Host &h) {
		return loop.until([&] { return !ended.empty() && !h.links->find(1, LinkLane::Control); });
	}
	bool dial(Host &h) {
		Result<bool> r;
		r.spawn(loop, h.links->dial(1, LinkLane::Control));
		assert(loop.until([&] { return r.value.has_value(); }));
		return *r.value;
	}
	char held() { return one.links->find(2, LinkLane::Control) ? one.links->find(2, LinkLane::Control)->remote.boot[0] : 0; }
	// Node 1's last check_boot call named the boot it holds now (hello.md, The boot check).
	bool last_names_held() { return !check.log.empty() && check.log.back() == held(); }
	void stop() {
		one.stop();
		for (auto &h : twos)
			h.stop();
	}
};

// Xapiand's B29 (A1): node 1 admits every boot and C (node 2, boot c) links. Node 1's check then
// refuses c, and B (node 2, boot b) dials: node 1 checks C's held hello again, then B's once more,
// B links, and C's link ends at both ends. Frames go to B and come from B; C's redial hears the
// check's code.
void boot_lapsed() {
	Copies k;
	k.open();
	auto &c = k.copy('c');
	auto &b = k.copy('b');
	assert(k.dial(c) && k.held() == 'c');
	k.check.refused = "c";
	const bool linked = k.dial(b);
	std::printf("boot_lapsed: node 1 holds c's link and now refuses c; b's dial %s; node 1 checked boots '%s'\n",
				linked ? "linked" : "was REFUSED", k.check.log.c_str());
	assert(linked);
	assert(k.ended_at_both(c));
	assert(k.held() == 'b' && k.ended == "c" && k.check.log == "cbcb" && k.last_names_held());
	const auto &s = k.one.links->stats();
	assert(s.established == 2 && s.boot_refused == 1 && s.refused == 0);
	k.loop.call([&] {
		k.one.links->find(2, LinkLane::Control)->connection->send("to b");
		b.links->find(1, LinkLane::Control)->connection->send("from b");
	});
	assert(k.loop.until([&] { return b.frames == 1 && k.framed.size() == 1; }));
	assert(b.received[0] == "to b" && k.framed == "b" && c.frames == 0);
	const bool again = k.dial(c);
	std::printf("boot_lapsed: c's link ended at node 1 ('%s') and at c; frames to and from b; c's redial %s, heard %zu reason %u\n",
				k.ended.c_str(), again ? "LINKED" : "refused", k.check_of(c).heard.size(),
				k.check_of(c).heard.empty() ? 0 : k.check_of(c).heard[0]);
	assert(!again && k.check_of(c).heard == std::vector<std::uint32_t>{BootCheck::code} && k.check.log == "cbcbc");
	assert(s.boot_refused == 2 && s.established == 2 && k.held() == 'b');
	k.stop();
}

// The held link wins, as before, in the other pairings: a newcomer of the held link's boot (no
// second check); of another boot while the check still admits the held one (checked again, kept);
// and of a boot the check refuses (refused with its code before the tie-break, no second check).
void boot_kept() {
	struct Row {
		const char *name;
		char newcomer;
		const char *refused, *log;
		std::uint64_t refusals, boot_refusals;
		std::vector<std::uint32_t> heard;
	};
	const Row rows[] = {{"same boot", 'c', "", "cc", 1, 0, {}},
						{"another boot, the held one admitted", 'b', "", "cbc", 1, 0, {}},
						{"another boot, refused itself", 'b', "b", "cb", 0, 1, {BootCheck::code}}};
	for (const auto &row : rows) {
		Copies k;
		k.open();
		auto &c = k.copy('c');
		auto &n = k.copy(row.newcomer);
		assert(k.dial(c));
		k.check.refused = row.refused;
		const bool linked = k.dial(n);
		const auto &s = k.one.links->stats();
		std::printf("boot_kept: %s: the newcomer %s; node 1 checked '%s', refused %llu, boot_refused %llu; c's link %s\n", row.name,
					linked ? "LINKED" : "was refused", k.check.log.c_str(), (unsigned long long)s.refused,
					(unsigned long long)s.boot_refused, k.held() == 'c' ? "kept" : "LOST");
		assert(!linked && k.held() == 'c' && k.ended.empty() && k.check.log == row.log);
		assert(k.last_names_held() == (row.boot_refusals == 0));  // a refused newcomer's own call stays last
		assert(s.established == 1 && s.refused == row.refusals && s.boot_refused == row.boot_refusals);
		assert(k.check_of(n).heard == row.heard && k.check_of(c).heard.empty());
		k.loop.call([&] { k.one.links->find(2, LinkLane::Control)->connection->send("to c"); });
		assert(k.loop.until([&] { return c.frames == 1; }) && n.frames == 0);
		k.stop();
	}
}

// Crossed dials: node 1 (the higher node's dial loses to it only when node 1's own dial is out)
// dials node 2 and reaches C while B dials node 1. With C's hello read and node 1's check of it
// held: a refused c loses to B (checked again), an admitted c wins as before. A c refused at B's
// accept and admitted again by the time node 1's own check of it returns still loses: node 1's
// dial gives up, since B's link counts. With C's reply not yet sent (C's check of node 1 held),
// node 1's dial wins as before, with no second check.
void boot_crossed() {
	struct Row {
		const char *name;
		bool read;
		const char *refused, *log;
		bool b_links, readmit;
		std::uint64_t refusals, boot_refusals;
	};
	const Row rows[] = {{"c's hello read, c refused now", true, "c", "cbcb", true, false, 0, 1},
						{"c's hello read, c refused, then admitted", true, "c", "cbcb", true, true, 1, 0},
						{"c's hello read, c admitted", true, "", "cbc", false, false, 1, 0},
						{"c's hello unread", false, "", "bc", false, false, 1, 0}};
	for (const auto &row : rows) {
		Copies k;
		auto &c = k.copy('c');
		auto &b = k.copy('b');
		k.open(&c);
		k.check.refused = row.refused;
		auto &holds = row.read ? k.check : k.check_of(c);  // node 1's check of c, or c's of node 1
		holds.hold = row.read ? 'c' : 'a';
		Result<bool> dialed;
		dialed.spawn(k.loop, k.one.links->dial(2, LinkLane::Control));
		assert(k.loop.until([&] { return holds.holding; }));
		const bool linked = k.dial(b);
		if (row.readmit)
			k.check.refused = "";  // node 1's own check of c returns admitted
		holds.released = true;
		assert(k.loop.until([&] { return dialed.value.has_value(); }));
		const auto &s = k.one.links->stats();
		std::printf("boot_crossed: %s: b's dial %s, node 1's %s; node 1 checked '%s', refused %llu, boot_refused %llu\n", row.name,
					linked ? "linked" : "was refused", *dialed.value ? "linked" : "lost", k.check.log.c_str(),
					(unsigned long long)s.refused, (unsigned long long)s.boot_refused);
		assert(linked == row.b_links && *dialed.value == !row.b_links && k.check.log == row.log);
		assert(k.held() == (row.b_links ? 'b' : 'c') && s.established == 1 && k.last_names_held());
		// The refused c is refused by node 1's own check of it too; an admitted c wins over b.
		assert(s.boot_refused == row.boot_refusals && s.refused == row.refusals);
		if (row.b_links)  // c accepted node 1's dial and started its link: it ends
			assert(k.loop.until([&] { return !c.links->find(1, LinkLane::Control); }) && c.links->stats().established == 1);
		k.stop();
	}
}
// Both refused: C holds the lane, B's own check admits b, and node 1 checks C's held hello again
// (refused), while the check comes to refuse b too before B's last call. B is refused with the
// code, and C's link ends all the same: nothing of node 2 stays linked to a boot the check refuses.
void boot_both_refused() {
	Copies k;
	k.open();
	auto &c = k.copy('c');
	auto &b = k.copy('b');
	assert(k.dial(c) && k.held() == 'c');
	k.check.refused = "c";
	k.check.hold = 'c';  // the second check of c, on C's held hello
	Result<bool> r;
	r.spawn(k.loop, b.links->dial(1, LinkLane::Control));
	assert(k.loop.until([&] { return k.check.holding; }));
	k.check.refused = "cb";
	k.check.released = true;
	assert(k.loop.until([&] { return r.value.has_value(); }));
	const auto &s = k.one.links->stats();
	std::printf("boot_both_refused: b's dial %s, heard %zu reason %u; node 1 checked '%s', holds '%c', ended '%s'; refused %llu, "
				"boot_refused %llu\n",
				*r.value ? "LINKED" : "was refused", k.check_of(b).heard.size(), k.check_of(b).heard.empty() ? 0 : k.check_of(b).heard[0],
				k.check.log.c_str(), k.held() ? k.held() : '-', k.ended.c_str(), (unsigned long long)s.refused,
				(unsigned long long)s.boot_refused);
	assert(!*r.value && k.check_of(b).heard == std::vector<std::uint32_t>{BootCheck::code} && k.check.log == "cbcb");
	assert(k.ended_at_both(c) && k.held() == 0 && k.ended == "c");
	assert(s.established == 1 && s.refused == 0 && s.boot_refused == 2);
	k.stop();
}
// The floors never rise and no hello offers a wire version this build lacks (hello.md, "The floor
// never rises"): Links refuses such options at construction.
void version_floor() {
	Loop loop;
	Host one(1, loop);
	auto refused = [&](auto edit) {
		LinkOptions options;
		edit(options);
		try {
			one.open({}, options);
		} catch (const std::invalid_argument &error) {
			return std::string_view(error.what()) == "links: a version range past this build's floors or wire_version";
		}
		return false;
	};
	const bool wire_min = refused([](LinkOptions &o) { o.wire_min = o.wire_max = wire_floor + 1; });
	const bool rpc_min = refused([](LinkOptions &o) { o.rpc_min = o.rpc_max = rpc_floor + 1; });
	const bool wire_max = refused([](LinkOptions &o) { o.wire_max = wire_version + 1; });
	std::printf("version_floor: wire_min %u, rpc_min %u and wire_max %u refused at construction: %d %d %d\n", wire_floor + 1,
				rpc_floor + 1, wire_version + 1, wire_min, rpc_min, wire_max);
	assert(wire_min && rpc_min && wire_max && !one.links);  // every other case opens at the defaults
}
// Two hosts whose Bulk dials cross (crossing-dials.md): node 1's boot is 'a', node 2's 'b'. Each
// end counts its links that fail, and closes a link that moves at once at its establishment (its
// handshake began before a rotating reload), as HostTransport moves it.
struct Crossing {
	struct Counts {
		std::uint64_t established1, established2, refused1, refused2;
	};
	Loop loop;
	BootCheck check1, check2;
	Host one{1, loop}, two{2, loop};
	std::size_t failed1 = 0, failed2 = 0;
	Crossing() {
		one.open(to(two), check1.options('a'));
		two.open(to(one), check2.options('b'));
		one.links->on_ended = [this](const Link &l) { failed1 += l.connection->end() == ConnectionEnd::failed; };
		two.links->on_ended = [this](const Link &l) { failed2 += l.connection->end() == ConnectionEnd::failed; };
		for (auto *h : {&one, &two})
			h->links->on_established = [links = h->links.get()](const Link &l) {
				if (l.rotation < links->rotation())
					l.connection->close();
			};
	}
	~Crossing() {
		one.stop();
		two.stop();
	}
	std::shared_ptr<Connection> connect(Host &from, NodeId peer) {
		Result<std::shared_ptr<Connection>> c;
		c.spawn(loop, from.links->connect(peer, LinkLane::Bulk));
		assert(loop.until([&] { return c.value.has_value(); }) && *c.value);
		return *c.value;
	}
	// A rotating reload at `h` that moves the link it holds, as HostTransport::rotate_links does.
	void rotate(Host &h, NodeId peer) {
		loop.call([&] {
			h.links->reload(context(names[h.node]), true);
			if (const auto *l = h.links->find(peer, LinkLane::Bulk); l && l->rotation < h.links->rotation())
				l->connection->close();
		});
	}
	// Once both dials ended and every close arrived: each dial's outcome, both ends' counts, and
	// the link that counts at both ends, dialed by `remains` (none when 0).
	void expect(const char *name, const Result<bool> &o1, const Result<bool> &o2, bool linked1, bool linked2, Counts want,
				NodeId remains) {
		assert(loop.until([&] { return o1.value && o2.value; }));
		loop.until([] { return false; }, 300ms);
		const auto &s1 = one.links->stats(), &s2 = two.links->stats();
		std::printf("%s: node 1's dial %s, node 2's %s; established %llu and %llu, refused %llu and %llu, failed %zu and %zu\n",
					name, *o1.value ? "linked" : "lost", *o2.value ? "linked" : "lost", (unsigned long long)s1.established,
					(unsigned long long)s2.established, (unsigned long long)s1.refused, (unsigned long long)s2.refused, failed1,
					failed2);
		assert(failed1 == 0 && failed2 == 0);  // no end aborted a link the other started
		assert(*o1.value == linked1 && *o2.value == linked2);
		assert(s1.established == want.established1 && s2.established == want.established2);
		assert(s1.refused == want.refused1 && s2.refused == want.refused2);
		if (remains)
			same_link(one, two, LinkLane::Bulk, remains);
		else
			assert(!one.links->find(2, LinkLane::Bulk) && !two.links->find(1, LinkLane::Bulk));
	}
};
// Crossed dials at a rotation (rpc-lane.md, Rotation): node 2's dial offers its hello, node 1
// holds its answer to it (its boot check), and node 1's dial crosses it. One that moves at once at
// node 2 (its accept began before node 2's rotating reload) is answered at once and counts for
// nothing there: node 2's own dial stays out and links at both ends. One that counts at node 2 is
// answered only once node 2's own dial has its answer: node 1 refuses that dial, and node 1's links.
void crossed_rotation() {
	for (const bool moved : {true, false}) {
		Crossing k;
		k.check1.hold = 'b';  // node 1's first check of node 2's boot: its accept of node 2's dial
		const auto c1 = k.connect(k.one, 2);
		if (moved)
			k.loop.call([&] { k.two.links->reload(context("two"), true); });
		const auto c2 = k.connect(k.two, 1);
		Result<bool> o1, o2;
		o2.spawn(k.loop, k.two.links->offer(1, LinkLane::Bulk, c2));
		assert(k.loop.until([&] { return k.check1.holding; }));
		o1.spawn(k.loop, k.one.links->offer(2, LinkLane::Bulk, c1));
		const bool answered = k.loop.until([&] { return o1.value.has_value(); }, moved ? 10s : 300ms);
		if (moved)  // node 2 closed node 1's link: node 1 holds none that counts
			assert(k.loop.until([&] { return !k.one.links->find(2, LinkLane::Bulk); }));
		k.check1.released = true;
		if (moved)
			k.expect("crossed_rotation: moved at node 2", o1, o2, true, true, {2, 2, 0, 0}, 2);
		else
			k.expect("crossed_rotation: counts at node 2", o1, o2, true, false, {1, 1, 1, 1}, 1);
		assert(answered == moved);  // node 2 answered node 1's dial while node 1's check held
	}
}
// Row 6 (F1): crossed as in crossed_rotation's counts row, and node 2 rotates while it holds its
// answer to node 1's dial. That dial now moves at once at node 2, so it is answered at once and
// node 2's own dial stays out; node 1 learns its link closed, then accepts node 2's dial, which
// links at both ends and moves at once at node 2. No link counts and none failed.
void crossed_after_adopt() {
	Crossing k;
	k.check1.hold = 'b';
	const auto c1 = k.connect(k.one, 2), c2 = k.connect(k.two, 1);
	Result<bool> o1, o2;
	o2.spawn(k.loop, k.two.links->offer(1, LinkLane::Bulk, c2));
	assert(k.loop.until([&] { return k.check1.holding; }));
	o1.spawn(k.loop, k.one.links->offer(2, LinkLane::Bulk, c1));
	const bool answered = k.loop.until([&] { return o1.value.has_value(); }, 300ms);
	k.rotate(k.two, 1);
	assert(k.loop.until([&] { return o1.value.has_value(); }));
	assert(k.loop.until([&] { return !k.one.links->find(2, LinkLane::Bulk) && !k.two.links->find(1, LinkLane::Bulk); }));
	k.check1.released = true;
	k.expect("crossed_after_adopt", o1, o2, true, true, {2, 2, 0, 0}, 0);
	assert(!answered);
}
// Row 7 (F2): node 1's dial began before node 1's rotating reload, so it moves at once at node 1
// and counts at node 2. Node 2 holds its answer until node 1 refuses node 2's dial (node 1's own
// is out), then accepts node 1's, which links at both ends and moves at once at node 1.
void crossed_lower_moved() {
	Crossing k;
	k.check1.hold = 'b';
	const auto c1 = k.connect(k.one, 2);
	k.loop.call([&] { k.one.links->reload(context("one"), true); });
	const auto c2 = k.connect(k.two, 1);
	Result<bool> o1, o2;
	o2.spawn(k.loop, k.two.links->offer(1, LinkLane::Bulk, c2));
	assert(k.loop.until([&] { return k.check1.holding; }));
	o1.spawn(k.loop, k.one.links->offer(2, LinkLane::Bulk, c1));
	const bool answered = k.loop.until([&] { return o1.value.has_value(); }, 300ms);
	assert(k.loop.until([&] { return !k.one.links->find(2, LinkLane::Bulk); }));
	k.check1.released = true;
	k.expect("crossed_lower_moved", o1, o2, true, false, {1, 1, 1, 1}, 0);
	assert(!answered);
}
// Row 10: node 1's dial is lost (its connection aborted) while node 2's check of it holds, before
// node 1 answers node 2's dial. Node 1, with nothing out, accepts node 2's dial, which links at
// both ends, and node 2 then refuses node 1's lost dial.
void crossed_lost_dial() {
	Crossing k;
	k.check1.hold = 'b';  // node 1's accept of node 2's dial
	k.check2.hold = 'a';  // node 2's accept of node 1's dial
	const auto c1 = k.connect(k.one, 2), c2 = k.connect(k.two, 1);
	Result<bool> o1, o2;
	o2.spawn(k.loop, k.two.links->offer(1, LinkLane::Bulk, c2));
	assert(k.loop.until([&] { return k.check1.holding; }));
	o1.spawn(k.loop, k.one.links->offer(2, LinkLane::Bulk, c1));
	assert(k.loop.until([&] { return k.check2.holding; }));
	k.loop.call([&] { c1->abort(); });
	assert(k.loop.until([&] { return o1.value.has_value(); }));
	k.check2.released = true;
	k.loop.until([] { return false; }, 300ms);  // node 2 answers node 1's dial, or holds that answer
	k.check1.released = true;
	k.expect("crossed_lost_dial", o1, o2, false, true, {1, 1, 0, 1}, 2);
}
// Row 13: node 1 accepts node 2's dial and, before node 2 reads that accept (node 2's check of it
// holds), rotates: the link stops counting at node 1 (supersede, its close not yet sent) and node
// 1 dials again. Node 2 holds its answer until its own dial has its answer, takes that link, and
// refuses node 1's new dial, which crossed it. Node 1 then closes the old link.
void replaced_crossing() {
	Crossing k;
	k.check2.hold = 'a';  // node 2's first check of node 1's boot: of node 1's reply to node 2's dial
	Result<bool> o1, o2;
	o2.spawn(k.loop, k.two.links->dial(1, LinkLane::Bulk));
	assert(k.loop.until([&] { return k.check2.holding && k.one.links->find(2, LinkLane::Bulk); }));
	std::shared_ptr<Connection> old;
	k.loop.call([&] {
		k.one.links->reload(context("one"), true);
		const auto *l = k.one.links->find(2, LinkLane::Bulk);
		old = l->connection;
		k.one.links->supersede(*l);
	});
	o1.spawn(k.loop, k.one.links->dial(2, LinkLane::Bulk));
	const bool answered = k.loop.until([&] { return o1.value.has_value(); }, 300ms);
	k.check2.released = true;
	assert(k.loop.until([&] { return o1.value && o2.value; }));
	k.loop.call([&] { old->close(); });
	k.expect("replaced_crossing", o1, o2, false, true, {1, 1, 1, 1}, 0);
	assert(!answered);
}
// Row 7 on a node of two loops (R1): node 2's `Links` A serves and hands Bulk to its owner B, as
// HostTransport runs one per loop, and a rotating reload reaches A (and, in the control row, B) before
// node 1's dial is answered. B lacks A's rotation in the skew row, so node 1's dial counts at
// B as at A: B answers it only once its own dial has its answer, and no end aborts a link.
void crossed_split_links() {
	for (const bool skew : {false, true}) {
		Crossing k;
		k.check1.hold = 'b';
		auto b = std::make_unique<Links>(k.loop.io.get_executor(), k.loop.ref(), context("two"), k.two.links->pins(), cluster(),
										 to(k.one), k.check2.options('b'));
		k.two.links->owner = [&](NodeId, LinkLane lane) { return lane == LinkLane::Bulk ? b.get() : k.two.links.get(); };
		std::size_t failed2 = 0;
		b->on_ended = [&](const Link &l) { failed2 += l.connection->end() == ConnectionEnd::failed; };
		b->on_established = [&](const Link &l) {
			if (l.rotation < b->rotation())
				l.connection->close();
		};
		k.loop.call([&] {
			k.two.links->reload(context("two"), true);
			if (!skew)
				b->reload(context("two"), true);
		});
		const auto c1 = k.connect(k.one, 2);  // accepted at A after its reload
		k.loop.call([&] { k.one.links->reload(context("one"), true); });  // node 1's dial moves at once at node 1
		Result<std::shared_ptr<Connection>> c2;
		c2.spawn(k.loop, b->connect(1, LinkLane::Bulk));
		assert(k.loop.until([&] { return c2.value.has_value(); }) && *c2.value);
		Result<bool> o1, o2;
		o2.spawn(k.loop, b->offer(1, LinkLane::Bulk, *c2.value));
		assert(k.loop.until([&] { return k.check1.holding; }));
		o1.spawn(k.loop, k.one.links->offer(2, LinkLane::Bulk, c1));
		const bool answered = k.loop.until([&] { return o1.value.has_value(); }, 300ms);
		assert(k.loop.until([&] { return !k.one.links->find(2, LinkLane::Bulk); }));
		k.check1.released = true;
		assert(k.loop.until([&] { return o1.value && o2.value; }));
		k.loop.until([] { return false; }, 300ms);
		const auto &s1 = k.one.links->stats(), &s2 = b->stats();
		std::printf("crossed_split_links: rotation at %s: node 1's dial %s, node 2's %s; established %llu and %llu, refused %llu "
					"and %llu, failed %zu and %zu\n",
					skew ? "A only" : "A and B", *o1.value ? "linked" : "lost", *o2.value ? "linked" : "lost",
					(unsigned long long)s1.established, (unsigned long long)s2.established, (unsigned long long)s1.refused,
					(unsigned long long)s2.refused, k.failed1, failed2);
		assert(k.failed1 == 0 && failed2 == 0);  // no end aborted a link the other started
		assert(*o1.value && !*o2.value);
		assert(s1.established == 1 && s2.established == 1 && s1.refused == 1 && s2.refused == 1);
		assert(!k.one.links->find(2, LinkLane::Bulk) && !b->find(1, LinkLane::Bulk));
		assert(!answered);  // node 2 answered node 1's dial only after its own dial's answer
		k.loop.call([&] { b->stop(); });
		assert(k.loop.until([&] { return b->drained(); }));
		k.loop.call([&] { k.two.links->owner = nullptr; });
	}
}
struct Case {
	const char *name;
	void (*run)();
};
constexpr Case cases[] = {{"dial", dial},	  {"simultaneous", simultaneous},	  {"draining", draining},
						  {"lookup", lookup}, {"threads", threads}, {"abandoned_dial", abandoned_dial},
						  {"flood", flood}, {"churn", churn},
						  {"resolver_outlives", resolver_outlives}, {"boot_lapsed", boot_lapsed},
						  {"boot_kept", boot_kept}, {"boot_crossed", boot_crossed},
						  {"boot_both_refused", boot_both_refused}, {"version_floor", version_floor},
						  {"crossed_rotation", crossed_rotation},
						  {"crossed_after_adopt", crossed_after_adopt}, {"crossed_lower_moved", crossed_lower_moved},
						  {"crossed_lost_dial", crossed_lost_dial}, {"replaced_crossing", replaced_crossing},
						  {"crossed_split_links", crossed_split_links}};
} // namespace

int main(int argc, char **argv) {
	assert(argc >= 2);
	fixture = argv[1];
	int ran = 0;
	for (const auto &c : cases) {
		if (argc > 2 && std::strcmp(argv[2], c.name) != 0)
			continue;
		c.run();
		++ran;
	}
	if (!ran) {
		std::fprintf(stderr, "unknown case\n");
		return 2;
	}
	std::printf("links: %d cases passed\n", ran);
	return 0;
}

// The groups suite's shared fixtures: the fixture directory and step log, Loop and Host, the helpers the cases share, and the raw peer and its gate
#pragma once

#include "consensus/driver.h"
#include "consensus/transport/host_transport.h"
#include "../support/ports.h"
#include "lag.h"
#include <completion/asio_completion.h>
#include <completion/native_completion.h>
#include <completion/posix.h>
#include <asio/executor_work_guard.hpp>
#include <asio/io_context.hpp>
#include <algorithm>
#include <array>
#include <cassert>
#include <condition_variable>
#include <csignal>
#include <cstddef>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <future>
#include <mutex>
#include <set>
#include <openssl/pem.h>
#include <netinet/in.h>
#include <poll.h>
#include <netinet/tcp.h>
#include <sys/ioctl.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <thread>
#include <unistd.h>
#ifdef __linux__
#include <sys/prctl.h>
#endif
#ifdef __APPLE__
#include <cxxabi.h>
#include <dlfcn.h>
#include <mach/mach.h>
#include <mach/mach_vm.h>
#include <sys/mbuf.h>
#include <sys/sysctl.h>
#endif

using namespace kronuz::consensus::transport;
using namespace kronuz::consensus;
using namespace kronuz::consensus::testing;
using namespace std::chrono_literals;
using tcp = asio::ip::tcp;
using steady = std::chrono::steady_clock;
namespace j = kronuz::journal;

namespace groups_test_detail {
namespace {
constexpr kronuz::journal::PosixIOOptions full_flush{kronuz::journal::FlushMode::full};
inline std::filesystem::path fixture;
inline const char *names[] = {"", "one", "two", "three", "four"};

inline Fingerprint pin_of(const std::string &name) {
	std::unique_ptr<BIO, decltype(&BIO_free)> input(BIO_new_file((fixture / (name + ".pem")).c_str(), "r"), BIO_free);
	std::unique_ptr<X509, decltype(&X509_free)> leaf(PEM_read_bio_X509(input.get(), nullptr, nullptr, nullptr), X509_free);
	assert(leaf);
	return key_pin(leaf.get());
}
inline std::shared_ptr<asio::ssl::context> context(const std::string &name) {
	auto c = std::make_shared<asio::ssl::context>(asio::ssl::context::tls);
	reactor::tls::configure(*c, {(fixture / (name + ".pem")).string(), (fixture / (name + ".key")).string(),
								 (fixture / "ca.pem").string()},
							reactor::tls::Role::Peer);
	return c;
}
inline std::uint64_t ms_since(steady::time_point t) {
	return std::uint64_t(std::chrono::duration_cast<std::chrono::milliseconds>(steady::now() - t).count());
}

// The step the case is in, printed as it starts and named by the watchdog.
inline const steady::time_point began = steady::now();
inline std::mutex step_mutex;
inline std::string current_step = "start";
inline void step(std::string what) {
	std::lock_guard hold(step_mutex);
	std::printf("[%6llu ms] %s\n", (unsigned long long)ms_since(began), what.c_str());
	current_step = std::move(what);
}

// One loop on its own thread.
struct Loop {
	asio::io_context io;
	task::asio_scheduler scheduler{io.get_executor()};
	asio::executor_work_guard<asio::io_context::executor_type> work = asio::make_work_guard(io);
	std::thread thread;
	void start() {
		thread = std::thread([this] { io.run(); });
	}
	void join() {
		work.reset();
		io.stop();
		if (thread.joinable())
			thread.join();
	}
	// Runs f on the loop and returns its result.
	template <class F> auto at(F f) -> decltype(f()) {
		std::packaged_task<decltype(f())()> call(std::move(f));
		auto result = call.get_future();
		asio::post(io, [&call] { call(); });
		return result.get();
	}
	~Loop() { join(); }
};

// One host: L group loops, then one bulk loop (loops[k] is the transport's loop k), a listener on
// loop 0 and the transport.
struct Host {
	NodeId node;
	std::uint32_t groups;
	std::vector<std::unique_ptr<Loop>> loops;
	tcp::acceptor acceptor;
	std::unique_ptr<HostTransport> transport;
	bool running = false, quiet = false;
	std::mutex opens_mutex;
	std::map<GroupId, GroupOpen> opens;  // the host's opens, which open_of reads
	Host(NodeId n, std::uint32_t L, std::uint16_t port = 0) : node(n), groups(L), loops(make(L + 1)), acceptor(loops[0]->io, {asio::ip::address_v4::loopback(), port}) {
		std::lock_guard hold(hosts_mutex);
		hosts.push_back(this);
	}
	static std::vector<std::unique_ptr<Loop>> make(std::uint32_t L) {
		std::vector<std::unique_ptr<Loop>> loops;
		for (std::uint32_t k = 0; k != L; ++k)
			loops.push_back(std::make_unique<Loop>());
		return loops;
	}
	std::uint16_t port() const { return acceptor.local_endpoint().port(); }
	// Without a member_of, the membership puts incarnation k on node k for k up to 4.
	void open(const std::map<NodeId, PeerAddress> &addresses, HostTransportOptions options = {}) {
		auto tls = context(names[node]);
		std::map<NodeId, Fingerprint> pins;
		for (NodeId n = 1; n <= 4; ++n)
			pins[n] = pin_of(names[n]);
		if (!options.member_of)
			options.member_of = [](GroupId, NodeId incarnation) -> std::optional<Member> {
				if (incarnation < 1 || incarnation > 4)
					return std::nullopt;
				return Member{incarnation, incarnation, MemberRole::Voter};
			};
		options.open_of = [this](GroupId g) {
			std::lock_guard hold(opens_mutex);
			return opens.at(g);
		};
		std::vector<HostLoop> at, bulk;
		for (auto &l : loops)
			(at.size() < groups ? at : bulk).push_back({l->io.get_executor(), task::scheduler_ref::of(l->scheduler)});
		Identity cluster{};
		cluster.fill('K');
		transport = std::make_unique<HostTransport>(at, bulk, tls, NodePins(node, pins, tls->native_handle()), cluster, addresses,
													options);
	}
	// On the group's loop: the host's open of `g` becomes `open`, and it stores g as `incarnation`.
	void store(GroupId g, NodeId incarnation, const GroupOpen &open) {
		{
			std::lock_guard hold(opens_mutex);
			opens[g] = open;
		}
		transport->store(g, incarnation);
	}
	// Before start(): stores each group as incarnation `node`, with `open`.
	void stores(const std::vector<GroupId> &groups, const GroupOpen &open = test_open()) {
		for (auto g : groups)
			store(g, node, open);
	}
	static GroupOpen test_open() {
		GroupOpen o;
		o.cluster.fill('T');
		o.group.fill('G');
		o.epoch.fill('E');
		o.profile.fill(0x5A);
		return o;
	}
	void start() {
		transport->serve(acceptor);
		for (auto &l : loops)
			l->start();
		running = true;
	}
	// Runs f on loop k, the group's, without waiting.
	template <class F> void post(std::uint32_t k, F f) { asio::post(loops[k]->io, std::move(f)); }
	// The transport stops and drains; the loops keep running.
	void quiesce() {
		if (!running || quiet)
			return;
		quiet = true;
		step("host " + std::to_string(node) + ": the transport stops");
		transport->stop();
		for (std::uint32_t k = 0; k != loops.size(); ++k) {
			step("host " + std::to_string(node) + ": loop " + std::to_string(k) + " drains");
			for (int i = 0; !loops[k]->at([&] { return transport->drained(k); }); ++i) {
				assert(i < 2000 && "transport drains");
				std::this_thread::sleep_for(5ms);
			}
		}
	}
	void stop() {
		if (!running)
			return;
		quiesce();
		step("host " + std::to_string(node) + ": the loops join");
		for (auto &l : loops)
			l->join();
		running = false;
	}
	~Host() {
		stop();
		std::lock_guard hold(hosts_mutex);
		std::erase(hosts, this);
	}
	// The live hosts, for the watchdog.
	static inline std::mutex hosts_mutex;
	static inline std::vector<Host *> hosts;
};

// Stack dumps begun and ended: odd while one runs. A dump can suspend the process, so a nap that
// overlaps one measures the dump, not the host: Stalls keeps it apart, in dump_stall.
inline std::atomic<std::uint64_t> dumps{0}, dump_stall{0};

inline std::map<NodeId, PeerAddress> addresses(std::initializer_list<const Host *> hosts) {
	std::map<NodeId, PeerAddress> r;
	for (auto *h : hosts)
		r[h->node] = {"127.0.0.1", h->port()};
	return r;
}
// The first group ids from 1000 that place on loop `k` of L.
inline std::vector<GroupId> groups_on(std::uint32_t L, std::uint32_t k, std::size_t n) {
	std::vector<GroupId> r;
	for (GroupId g = 1000; r.size() < n; ++g)
		if (j::host_detail::loop(j::host_detail::slot(g), L) == k)
			r.push_back(g);
	return r;
}
// Heartbeats as one loop sees them: how many, and the longest time between two.
struct Beats {
	steady::time_point last{};
	std::uint64_t worst = 0;
	std::atomic<std::uint64_t> count{0};
	void beat() {
		const auto now = steady::now();
		if (last != steady::time_point{})
			worst = std::max<std::uint64_t>(worst, std::chrono::duration_cast<std::chrono::milliseconds>(now - last).count());
		last = now;
		++count;
	}
};
// Sends `send` from the test thread until `arrived` holds: the connection is up.
template <class S, class A> void warm(S send, A arrived) {
	for (int i = 0; !arrived(); ++i) {
		assert(i < 1000 && "the connection comes up");
		send();
		std::this_thread::sleep_for(10ms);
	}
}
// A FetchReader of `f`'s bytes for a name (nullopt: none), built when the name is looked up.
template <class F> FetchReader bytes_reader(F f) {
	return [f = std::move(f)](std::string_view name) -> std::optional<FetchFile> {
		auto bytes = f(name);
		if (!bytes)
			return std::nullopt;
		return in_memory(std::move(*bytes));
	};
}
inline std::string number(std::uint64_t v) {
	std::string s;
	j::put64(s, v);
	return s;
}
inline std::uint64_t number(std::string_view s) { return j::get64(s); }

// The longest oversleep of a 10 ms nap while it runs: how long the host stopped this process. A
// nap that overlaps a stack dump does not count.
struct Stalls {
	std::atomic<bool> done{false};
	std::atomic<std::uint64_t> worst{0};
	std::thread thread{[this] {
		while (!done) {
			const auto t = steady::now();
			const auto d = dumps.load();
			std::this_thread::sleep_for(10ms);
			const auto ms = ms_since(t);
			auto &into = d % 2 == 0 && dumps.load() == d ? worst : dump_stall;
			into = std::max<std::uint64_t>(into, ms - std::min<std::uint64_t>(ms, 10));
		}
	}};
	std::uint64_t stop() {
		done = true;
		thread.join();
		return worst;
	}
};
// Runs a timing case; one the host stalled for 250 ms or more runs again, at most twice.
inline void timed(const char *name, const std::function<bool()> &run) {
	for (int attempt = 1;; ++attempt) {
		step(std::string(name) + ": attempt " + std::to_string(attempt));
		Stalls stalls;
		const bool ok = run();
		const auto worst = stalls.stop();
		if (ok)
			return;
		if (worst < 250 || attempt == 3) {
			std::printf("%s: FAILED (worst stall %llu ms)\n", name, (unsigned long long)worst);
			std::exit(1);
		}
		std::printf("%s: the host stalled %llu ms; again\n", name, (unsigned long long)worst);
	}
}

// The sum of a counter over a host's loops, its bulk loop included.
inline std::uint64_t total(Host &h, std::atomic<std::uint64_t> HostTransportStats::*counter) {
	std::uint64_t sum = 0;
	for (std::uint32_t k = 0; k != h.loops.size(); ++k)
		sum += (h.transport->stats(k).*counter).load();
	return sum;
}

// Polls `done` every 50 ms for up to `limit_ms`.
template <class F> bool until(F done, std::uint64_t limit_ms) {
	for (const auto start = steady::now(); !done(); std::this_thread::sleep_for(50ms))
		if (ms_since(start) > limit_ms)
			return false;
	return true;
}

// A node over raw Links, not a HostTransport, on its own loop: it sends the frames a case writes,
// counts the closed frames it hears and the frames over 1 MiB, and sums the credit per group.
struct RawPeer {
	Loop loop;
	std::unique_ptr<Links> links;
	std::atomic<const Link *> link{nullptr};
	std::atomic<int> ended{0};
	std::atomic<std::uint64_t> closed{0}, credits{0}, credited{0}, big{0}, controls{0};
	std::atomic<std::uint64_t> credits_at_control{~0ull};  // credit frames read before the first control frame
	std::map<GroupId, std::uint64_t> credit;  // on the loop
	RawPeer(NodeId node, NodeId to, std::uint16_t port, LinkOptions options = {}) {
		auto tls = context(names[node]);
		std::map<NodeId, Fingerprint> pins;
		for (NodeId n = 1; n <= 4; ++n)
			pins[n] = pin_of(names[n]);
		Identity cluster{};
		cluster.fill('K');
		links = std::make_unique<Links>(loop.io.get_executor(), task::scheduler_ref::of(loop.scheduler), tls,
										NodePins(node, pins, tls->native_handle()), cluster,
										std::map<NodeId, PeerAddress>{{to, {"127.0.0.1", port}}}, options);
		links->on_established = [this](const Link &l) { link = &l; };
		links->on_ended = [this](const Link &l) {
			if (link == &l)
				link = nullptr;
			++ended;
		};
		links->on_frame = [this](const Link &, std::string_view f) {
			closed += f.size() == closed_frame && f[0] == char(FrameKind::closed);
			if (f.size() == 1 + 8 + 8 && f[0] == char(FrameKind::credit)) {
				auto rest = f.substr(1);
				const auto g = j::get64(rest), bytes = j::get64(rest);
				credit[g] += bytes;
				credited += bytes;
				++credits;
			}
			big += f.size() > 1 << 20;
			if (!f.empty() && f[0] == char(FrameKind::control) && !controls++)
				credits_at_control = credits.load();
		};
		loop.start();
	}
	// Dials `to` on Control: whether the connection came up within 10 s.
	bool dial(NodeId to) {
		loop.at([&] {
			task::spawn(task::scheduler_ref::of(loop.scheduler), links->dial(to, LinkLane::Control),
						[](std::exception_ptr, std::optional<bool>) {});
		});
		return until([&] { return link.load() != nullptr; }, 10'000);
	}
	void send(const std::string &frame) {
		loop.at([&] { link.load()->connection->send(frame); });
	}
	void send(const std::vector<std::string> &frames) {
		loop.at([&] {
			for (auto &f : frames)
				link.load()->connection->send(f);
		});
	}
	// Closes the connection gracefully: whether it ended within 10 s.
	bool retire(NodeId to) {
		const int before = ended;
		loop.at([&] { links->retire(to, LinkLane::Control); });
		return until([&] { return ended > before; }, 10'000);
	}
	// A frame of `g` from incarnation `source` to `destination`, control unless `kind` says.
	static std::string frame(GroupId g, NodeId source, NodeId destination, const std::string &payload,
							 FrameKind kind = FrameKind::control) {
		std::string f(1, char(kind));
		j::put64(f, g);
		j::put64(f, source);
		j::put64(f, destination);
		return f + payload;
	}
	~RawPeer() {
		loop.at([&] { links->stop(); });
		const bool stopped = until([&] { return loop.at([&] { return links->drained(); }); }, 10'000);
		assert(stopped && "the raw peer's links drain");
		loop.at([&] { links.reset(); });
	}
};

// A TCP relay on its own threads from one dialer to `to`: bytes toward `to` always pass; while
// held, bytes back stay unread, so the far end's sends back up in its own queue once its socket's
// buffer and the relay's 64 KiB receive buffer fill.
struct Gate {
	int listener = -1, near = -1, far = -1;
	std::mutex mutex;
	std::condition_variable changed;
	bool held = false, stopping = false;
	std::thread relay, down;
	explicit Gate(std::uint16_t to) {
		listener = ::socket(AF_INET, SOCK_STREAM, 0);
		const auto at = loopback(0);
		const bool listening = listener >= 0 && ::bind(listener, (const sockaddr *)&at, sizeof at) == 0 && ::listen(listener, 1) == 0;
		assert(listening);
		relay = std::thread([this, to] { run(to); });
	}
	std::uint16_t port() const {
		sockaddr_in at{};
		socklen_t size = sizeof at;
		::getsockname(listener, (sockaddr *)&at, &size);
		return ntohs(at.sin_port);
	}
	void hold(bool on) {
		std::lock_guard lock(mutex);
		held = on;
		changed.notify_all();
	}
	~Gate() {
		{
			std::lock_guard lock(mutex);
			stopping = true;
			for (int fd : {near, far})
				if (fd >= 0)
					::shutdown(fd, SHUT_RDWR);
			changed.notify_all();
		}
		relay.join();
		if (down.joinable())
			down.join();
		for (int fd : {listener, near, far})
			if (fd >= 0)
				::close(fd);
	}

  private:
	static sockaddr_in loopback(std::uint16_t port) {
		sockaddr_in at{};
		at.sin_family = AF_INET;
		at.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
		at.sin_port = htons(port);
		return at;
	}
	// Accepts the dialer, dials `to` with a 64 KiB receive buffer, then relays both ways.
	void run(std::uint16_t to) {
		int in = -1;
		for (pollfd p{listener, POLLIN, 0}; in < 0;) {
			if (std::lock_guard lock(mutex); stopping)
				return;
			if (::poll(&p, 1, 50) == 1)
				in = ::accept(listener, nullptr, nullptr);
		}
		const int out = ::socket(AF_INET, SOCK_STREAM, 0), small = 64 * 1024;
		::setsockopt(out, SOL_SOCKET, SO_RCVBUF, &small, sizeof small);
#ifdef SO_NOSIGPIPE
		const int one = 1;
		for (int fd : {in, out})
			::setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &one, sizeof one);
#endif
		const auto at = loopback(to);
		const bool connected = ::connect(out, (const sockaddr *)&at, sizeof at) == 0;
		{
			std::lock_guard lock(mutex);
			near = in;
			far = out;
			if (stopping)
				return;
			down = std::thread([this, in, out] { pump(out, in, true); });
		}
		if (connected)
			pump(in, out, false);
	}
	// Copies `from` to `to` until either ends, waiting while held when `gated`.
	void pump(int from, int to, bool gated) {
		std::vector<char> buffer(64 * 1024);
		for (bool more = true; more;) {
			if (gated) {
				std::unique_lock lock(mutex);
				changed.wait(lock, [&] { return !held || stopping; });
				if (stopping)
					break;
			}
			const auto n = ::read(from, buffer.data(), buffer.size());
			more = n > 0;
			for (ssize_t at = 0; more && at < n;) {
				const auto w = ::write(to, buffer.data() + at, std::size_t(n - at));
				more = w > 0;
				at += std::max<ssize_t>(w, 0);
			}
		}
		::shutdown(to, SHUT_WR);
	}
};
}  // namespace groups_test_detail

// The cases each piece defines, which main runs.
bool credit();
bool reader();
void refill();
void backlog();
void owe_order();
void receive_bound();
void threads();
bool upload();
void scan();
void order();
void budgets();
void post_bound();
void joiner();
void lagging();
void relayout();
void identity();
void leftover();
void reconnect();
void driver();
void install();
void quiescent();
void quiescent_fence();
void rotate_install(const char *name, bool at_receiver, bool hold_reads);
void slow_sync();

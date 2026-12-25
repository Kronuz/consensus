// The host transport over loopback with the TLS fixture, every loop on its own thread:
//   threads  two hosts of 4 loops exchange 64 groups' frames both ways: each arrives on its
//            group's loop, in order, batched per loop and posted once per read (run under TSan)
//   credit   a group whose loop is stalled holds only its own window; another group's
//            heartbeats go on
//   reader   reader_test: a group with full admission for 3 s, whose frames are refused, never
//            delays another group's heartbeat on the same loop past the 1,000 ms election timeout
//   upload   a maximal upload (2 MiB appends of 1 MiB commands) to a reader throttled to 40 MB/s
//            never delays another group's heartbeat or vote past the election timeout, or past 1.6
//            windows of the reader's measured delivery time when the runner slows it
//   driver   three Drivers' Sinks over the transport: a three-voter group elects, commits and
//            survives a peer's restart; then slow-sync
//   slow-sync a follower's journal operation held 6 s on a loop that also carries its links: no
//            peer is lost, the leader keeps its term, commits go on (run by driver too)
//   refill   credit comes back: for refused frames, and with a new connection after the
//            receiver restarts with the window full
//   identity the per-frame rule and the group-open exchange over the wire: each refusal, with
//            the receiver's counters; a refused group opens once stored; a store opens it again
//   joiner   frame_admission: a joiner (empty membership) catches up as a learner and is promoted
//   lagging  frame_admission: a follower that missed a voter's addition catches up from it
//   leftover a read that fails partway hands its frames over under its own connection
//   reconnect a peer's open holds on its connection only: on the next one, its frames are refused
//            until it opens the group again
//   backlog  credit owed while the connection cannot send merges per group and comes back whole
//   relayout a host restarted with another L serves every group from its new loop
//   scan     the groups a feed visits per frame stay constant at 100, 1,000 and 10,000 groups
//   order    control first, round robin across ready groups and per-group credit, as values
//   fetch-alongside-consensus  rounds of four 8 MiB lane fetches both ways through 1 MiB budgets
//            while the group commits: each fetch exact, each commit within 2 s, the leader's term kept
//   fetch-alongside-leader-sync  the same with the leader's next sync held 6 s: it may lose the
//            term (its Core does not drive while its persistence is out), and the rest holds
//   install  a follower cut off while the leader checkpoints past it installs the leader's image
//            (three chunks, as transfer frames on Bulk), validated and activated, then applies
//            entries past its boundary (consensus-driver-install A1)
//   rotate-sender, rotate-receiver  consensus-rotate C11: install's transfer of a 64 MiB image, a
//            call held on the same Bulk link, and a rotating reload at the leader (the sender) or
//            at the follower (the receiver) mid-transfer: the image activated is byte-equal, every
//            transfer frame sent is delivered once, refused and malformed 0 at the receiver, no
//            node's term changes, the held call ok (control: rotate-drained-abort)
//   rotate-held  N14: rotate-receiver with node 3's Bulk connections made before the rotate
//            reading nothing from it until its replacement link is up and 200 ms more, so the
//            leader's frames in flight on the old link are unread while both links are up:
//            refused 0, every frame once (control: groups-follow-new)
// A timing case the host stalled (a 250 ms oversleep) runs again, at most twice. Each step prints
// as it starts; a case still running after 100 s prints its step, which loops stopped turning
// and every thread's stack, then exits 3.
//   consensus_transport_groups_test <fixture dir> case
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

namespace {
constexpr kronuz::journal::PosixIOOptions full_flush{kronuz::journal::FlushMode::full};
std::filesystem::path fixture;
const char *names[] = {"", "one", "two", "three", "four"};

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
std::uint64_t ms_since(steady::time_point t) {
	return std::uint64_t(std::chrono::duration_cast<std::chrono::milliseconds>(steady::now() - t).count());
}

// The step the case is in, printed as it starts and named by the watchdog.
const steady::time_point began = steady::now();
std::mutex step_mutex;
std::string current_step = "start";
void step(std::string what) {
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
std::atomic<std::uint64_t> dumps{0}, dump_stall{0};
void print_stacks();
// What a case that hangs leaves: its step, each host's loops (turning, blocked or stopped) with
// their counters, and every thread's stack.
void report_hang() {
	{
		std::lock_guard hold(step_mutex);
		std::printf("HUNG after %llu ms in step: %s\n", (unsigned long long)ms_since(began), current_step.c_str());
	}
	{
		std::lock_guard hold(Host::hosts_mutex);
		for (auto *h : Host::hosts)
			for (std::uint32_t k = 0; k != h->loops.size(); ++k) {
				auto &loop = *h->loops[k];
				auto turned = std::make_shared<std::atomic<bool>>(false);
				if (!loop.io.stopped())
					asio::post(loop.io, [turned] { *turned = true; });
				for (int i = 0; i != 100 && !*turned; ++i)
					std::this_thread::sleep_for(10ms);
				const char *state = loop.io.stopped() ? "stopped" : *turned ? "turning" : "BLOCKED for 1 s";
				std::printf("host %llu loop %u: %s", (unsigned long long)h->node, k, state);
				if (h->transport) {
					const auto &s = h->transport->stats(k);
					std::printf("; links %llu sent %llu received %llu reads %llu posts %llu dropped %llu refused %llu",
								(unsigned long long)s.links, (unsigned long long)s.sent, (unsigned long long)s.received,
								(unsigned long long)s.reads, (unsigned long long)s.posts, (unsigned long long)s.dropped,
								(unsigned long long)s.refused);
				}
				std::printf("\n");
			}
	}
	print_stacks();
}
// Every thread's stack, to stdout.
void print_stacks() {
	const auto pid = std::to_string(::getpid());
#ifdef __APPLE__
	const std::string stacks = "sample " + pid + " 1 -file /dev/stdout 2>&1";
#else
	const std::string stacks = "gdb -p " + pid + " -batch -ex 'thread apply all bt' 2>&1";
#endif
	std::fflush(stdout);
	++dumps;
	const bool sampled = std::system(stacks.c_str()) == 0;
	++dumps;
	if (!sampled)
		std::printf("(no stacks: %s failed)\n", stacks.c_str());
	std::fflush(stdout);
}
// A thread's user and system time in microseconds, and on macOS its run state (R runnable, S
// stopped, W waiting, U uninterruptible).
std::uint64_t thread_cpu_us(std::thread &thread, char &state) {
#ifdef __APPLE__
	thread_basic_info_data_t info{};
	mach_msg_type_number_t n = THREAD_BASIC_INFO_COUNT;
	if (thread_info(pthread_mach_thread_np(thread.native_handle()), THREAD_BASIC_INFO, thread_info_t(&info), &n) != KERN_SUCCESS)
		return 0;
	state = "?RSWUH"[info.run_state >= 1 && info.run_state <= 5 ? info.run_state : 0];
	return std::uint64_t(info.user_time.seconds + info.system_time.seconds) * 1000000 +
		   std::uint64_t(info.user_time.microseconds + info.system_time.microseconds);
#else
	clockid_t clock;
	timespec t{};
	if (pthread_getcpuclockid(thread.native_handle(), &clock) != 0 || clock_gettime(clock, &t) != 0)
		return 0;
	return std::uint64_t(t.tv_sec) * 1000000 + std::uint64_t(t.tv_nsec) / 1000;
#endif
}
// Reports a hang and exits 3 once `limit` passes, unless done() came first.
class Watchdog {
  public:
	explicit Watchdog(std::chrono::seconds limit)
		: thread_([this, limit] {
			  std::unique_lock lock(mutex_);
			  if (wake_.wait_for(lock, limit, [this] { return done_; }))
				  return;
			  lock.unlock();
			  report_hang();
			  std::_Exit(3);
		  }) {}
	~Watchdog() {
		{
			std::lock_guard hold(mutex_);
			done_ = true;
		}
		wake_.notify_all();
		thread_.join();
	}

  private:
	std::mutex mutex_;
	std::condition_variable wake_;
	bool done_ = false;
	std::thread thread_;
};
std::map<NodeId, PeerAddress> addresses(std::initializer_list<const Host *> hosts) {
	std::map<NodeId, PeerAddress> r;
	for (auto *h : hosts)
		r[h->node] = {"127.0.0.1", h->port()};
	return r;
}
// The first group ids from 1000 that place on loop `k` of L.
std::vector<GroupId> groups_on(std::uint32_t L, std::uint32_t k, std::size_t n) {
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
std::string number(std::uint64_t v) {
	std::string s;
	j::put64(s, v);
	return s;
}
std::uint64_t number(std::string_view s) { return j::get64(s); }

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
void timed(const char *name, const std::function<bool()> &run) {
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

// The sum of a counter over a host's loops, its bulk loop included.
std::uint64_t total(Host &h, std::atomic<std::uint64_t> HostTransportStats::*counter) {
	std::uint64_t sum = 0;
	for (std::uint32_t k = 0; k != h.loops.size(); ++k)
		sum += (h.transport->stats(k).*counter).load();
	return sum;
}
// Each loopback TCP socket of this process on `ports`: local and peer port, bytes unread
// (FIONREAD), bytes in its send buffer, and on macOS the windows, cwnd, RTO and retransmits.
std::string sockets(std::initializer_list<std::uint16_t> ports) {
	std::string r;
	for (int fd = 3; fd != 1024; ++fd) {
		sockaddr_in local{}, peer{};
		socklen_t a = sizeof local, b = sizeof peer;
		if (::getsockname(fd, reinterpret_cast<sockaddr *>(&local), &a) != 0 || local.sin_family != AF_INET ||
			::getpeername(fd, reinterpret_cast<sockaddr *>(&peer), &b) != 0)
			continue;
		const auto lp = ntohs(local.sin_port), pp = ntohs(peer.sin_port);
		if (std::find(ports.begin(), ports.end(), lp) == ports.end() && std::find(ports.begin(), ports.end(), pp) == ports.end())
			continue;
		int unread = -1, unsent = -1;
		::ioctl(fd, FIONREAD, &unread);
#if defined(SO_NWRITE)
		socklen_t n = sizeof unsent;
		::getsockopt(fd, SOL_SOCKET, SO_NWRITE, &unsent, &n);
#elif defined(SIOCOUTQ)
		::ioctl(fd, SIOCOUTQ, &unsent);
#endif
		char line[256];
		std::snprintf(line, sizeof line, " [%u>%u unread %d sndq %d", lp, pp, unread, unsent);
		r += line;
#if defined(TCP_CONNECTION_INFO)
		tcp_connection_info i{};
		socklen_t m = sizeof i;
		if (::getsockopt(fd, IPPROTO_TCP, TCP_CONNECTION_INFO, &i, &m) == 0) {
			std::snprintf(line, sizeof line, " sndwnd %u rcvwnd %u cwnd %u rto %u srtt %u rexmit %llu", i.tcpi_snd_wnd, i.tcpi_rcv_wnd,
						  i.tcpi_snd_cwnd, i.tcpi_rto, i.tcpi_srtt, (unsigned long long)i.tcpi_txretransmitpackets);
			r += line;
		}
#endif
		r += "]";
	}
	return r;
}
// Kernel stacks of a loop stuck in an uninterruptible kernel wait (macOS on a CI runner, or
// GROUPS_PROBE_SPINDUMP naming the file): the first such sample starts `sudo -n spindump` on this
// process for 3 s in the background; a failed run prints the report's threads in write, a socket
// call or the sampler. Kernel frames print raw, `kernel + 0xN` from the loaded kernel's base: a
// runner's kernel exports too few symbols to name them (nearest-export names are wrong), so they are
// symbolicated offline against the Kernel Debug Kit of the printed build and UUID (CI downloads none).
class Spindump {
  public:
	explicit Spindump(std::string label = "upload") : label_(std::move(label)) {}
	void start() {
#ifdef __APPLE__
		const char *named = std::getenv("GROUPS_PROBE_SPINDUMP"), *ci = std::getenv("GITHUB_ACTIONS");
		if (started_ || !((named && *named) || (ci && std::strcmp(ci, "true") == 0)))
			return;
		started_ = true;
		path_ = named && *named ? named : "spindump-" + label_ + "-" + std::to_string(::getpid()) + ".txt";
		// .build: the OS build; .text: the on-disk kernel's unslid __TEXT address.
		const std::string command = "(sudo -n spindump " + std::to_string(::getpid()) + " 3 10 -o '" + path_ + "' > /dev/null 2>&1; sw_vers -buildVersion > '" +
									path_ + ".build' 2> /dev/null; otool -l /System/Library/Kernels/kernel 2> /dev/null | awk '/segname __TEXT$/{f=1} f&&/vmaddr/{print $2; exit}' > '" +
									path_ + ".text'; touch '" + path_ + ".done') &";
		(void)std::system(command.c_str());
#endif
	}
	// Waits up to 30 s for the report, then prints the build, the kernel's UUID, base and slide, and its threads that match.
	void print() const {
		if (!started_)
			return;
		for (int i = 0; i != 300 && !std::filesystem::exists(path_ + ".done"); ++i)
			std::this_thread::sleep_for(100ms);
		std::ifstream in(path_);
		if (!in) {
			std::printf("%s: spindump %s: no report (sudo -n spindump failed)\n", label_.c_str(), path_.c_str());
			return;
		}
		std::string line, block, image;
		std::vector<std::string> lines;
		while (std::getline(in, line)) {
			if (image.empty() && line.find("kernel (") != std::string::npos && line.find("/System/Library/Kernels/kernel") != std::string::npos)
				image = line;
			lines.push_back(std::move(line));
		}
		const auto uuid = image.find('<') == std::string::npos ? std::string("unknown") : image.substr(image.find('<') + 1, image.find('>') - image.find('<') - 1);
		const auto base = image.find("0x") == std::string::npos ? 0ull : std::strtoull(image.c_str() + image.find("0x"), nullptr, 16);
		const auto unslid = std::strtoull(first_line(path_ + ".text").c_str(), nullptr, 16);
		char slide[40] = "unknown";
		if (base && unslid)
			std::snprintf(slide, sizeof slide, "0x%llx", base - unslid);
		std::printf("%s: spindump %s: kernel frames are raw (kernel + 0xN, N from the loaded base); symbolicate offline against the "
					"Kernel Debug Kit for the OS build and UUID below (CI does not download it)\n"
					"%s: kernel build %s uuid %s base 0x%llx slide %s unslid __TEXT 0x%llx\n",
					label_.c_str(), path_.c_str(), label_.c_str(), first_line(path_ + ".build").c_str(), uuid.c_str(), base, slide, unslid);
		int printed = 0;
		const auto flush = [&] {
			for (const char *mark : {"write", "flush", "getsockopt", "ioctl", "getsockname", "getpeername", "sockets("})
				if (block.find(mark) != std::string::npos && printed < 600) {
					std::fputs(block.c_str(), stdout);
					printed += int(std::count(block.begin(), block.end(), '\n'));
					break;
				}
			block.clear();
		};
		for (const auto &l : lines) {
			if (l.rfind("  Thread 0x", 0) == 0)
				flush();
			if (!block.empty() || l.rfind("  Thread 0x", 0) == 0)
				block += raw(l) + "\n";
		}
		flush();
	}

  private:
	static std::string first_line(const std::string &path) {
		std::ifstream in(path);
		std::string r;
		std::getline(in, r);
		return r;
	}
	// "??? (kernel + N) [0xADDRESS]" as "kernel + 0xN [0xADDRESS]".
	static std::string raw(const std::string &line) {
		static const std::string mark = "??? (kernel + ";
		const auto at = line.find(mark);
		if (at == std::string::npos)
			return line;
		char *end = nullptr;
		const auto offset = std::strtoull(line.c_str() + at + mark.size(), &end, 10);
		if (*end != ')')
			return line;
		char hex[40];
		std::snprintf(hex, sizeof hex, "kernel + 0x%llx", offset);
		return line.substr(0, at) + hex + (end + 1);
	}
	std::string label_;
	bool started_ = false;
	std::string path_;
};
// The thread's program counter and up to 7 return addresses by its frame pointers, read while
// it is suspended and named once it resumes (dladdr may take a lock the thread holds).
std::string loop_stack(Loop &loop) {
	std::string r;
#ifdef __APPLE__
	const auto thread = pthread_mach_thread_np(loop.thread.native_handle());
	std::uintptr_t pcs[8] = {}, pc = 0, fp = 0;
	std::size_t n = 0;
	if (thread_suspend(thread) != KERN_SUCCESS)
		return r;
#if defined(__x86_64__)
	x86_thread_state64_t s{};
	mach_msg_type_number_t count = x86_THREAD_STATE64_COUNT;
	if (thread_get_state(thread, x86_THREAD_STATE64, thread_state_t(&s), &count) == KERN_SUCCESS)
		pc = s.__rip, fp = s.__rbp;
#elif defined(__arm64__)
	arm_thread_state64_t s{};
	mach_msg_type_number_t count = ARM_THREAD_STATE64_COUNT;
	if (thread_get_state(thread, ARM_THREAD_STATE64, thread_state_t(&s), &count) == KERN_SUCCESS)
		pc = arm_thread_state64_get_pc(s), fp = arm_thread_state64_get_fp(s);
#endif
	pcs[n++] = pc;
	while (fp && n != 8) {
		std::uintptr_t frame[2] = {};
		mach_vm_size_t got = 0;
		if (mach_vm_read_overwrite(mach_task_self(), fp, sizeof frame, mach_vm_address_t(frame), &got) != KERN_SUCCESS ||
			got != sizeof frame || frame[0] <= fp)
			break;
		pcs[n++] = frame[1];
		fp = frame[0];
	}
	thread_resume(thread);
	for (std::size_t i = 0; i != n && pcs[i]; ++i) {
		Dl_info info{};
		std::string name = "?";
		std::uintptr_t base = 0;
		if (dladdr(reinterpret_cast<void *>(pcs[i]), &info) && info.dli_sname) {
			int status = 0;
			char *plain = abi::__cxa_demangle(info.dli_sname, nullptr, nullptr, &status);
			name = plain ? plain : info.dli_sname;
			std::free(plain);
			base = reinterpret_cast<std::uintptr_t>(info.dli_saddr);
		} else if (info.dli_fname) {
			name = std::filesystem::path(info.dli_fname).filename().string();
			base = reinterpret_cast<std::uintptr_t>(info.dli_fbase);
		}
		if (name.size() > 72)
			name.resize(72);
		char at[24];
		std::snprintf(at, sizeof at, "+0x%llx", (unsigned long long)(pcs[i] - base));
		r += (i ? " < " : " pc ") + name + at;
	}
#else
	(void)loop;
#endif
	return r;
}
// How a thread entered the kernel last (macOS): its trap number (x86_64: 14 a page fault, else a
// syscall's class) and fault address, or (arm64) its exception syndrome and fault address.
std::string kernel_entry(Loop &loop) {
	char r[96] = "";
#ifdef __APPLE__
	const auto thread = pthread_mach_thread_np(loop.thread.native_handle());
#if defined(__x86_64__)
	x86_exception_state64_t e{};
	mach_msg_type_number_t count = x86_EXCEPTION_STATE64_COUNT;
	if (thread_get_state(thread, x86_EXCEPTION_STATE64, thread_state_t(&e), &count) == KERN_SUCCESS)
		std::snprintf(r, sizeof r, " trap %u err 0x%x addr 0x%llx", unsigned(e.__trapno), unsigned(e.__err), (unsigned long long)e.__faultvaddr);
#elif defined(__arm64__)
	arm_exception_state64_t e{};
	mach_msg_type_number_t count = ARM_EXCEPTION_STATE64_COUNT;
	if (thread_get_state(thread, ARM_EXCEPTION_STATE64, thread_state_t(&e), &count) == KERN_SUCCESS)
		std::snprintf(r, sizeof r, " esr 0x%x far 0x%llx", unsigned(e.__esr), (unsigned long long)e.__far);
#endif
#else
	(void)loop;
#endif
	return r;
}
// Each loop of the hosts, every sample: how long the stamp posted to it last has waited (0 once
// it ran), its thread's CPU ms since the last sample, its run state on macOS (R runnable, W
// waiting, U uninterruptible, S stopped) and, once a stamp waits 250 ms, the thread's stack.
// A stuck loop that waits is blocked in a call; one with CPU and a moving stack runs a long
// handler; one runnable with a stack that does not move is a thread the host does not run.
class LoopProbe {
  public:
	explicit LoopProbe(std::initializer_list<Host *> hosts) {
		for (auto *h : hosts)
			for (std::uint32_t k = 0; k != h->loops.size(); ++k)
				loops_.push_back({h->node, k, h->loops[k].get()});
	}
	std::string sample() {
		std::string r;
		for (auto &l : loops_) {
			const auto now = steady::now();
			const std::uint64_t age = *l.ran ? 0 : std::uint64_t(std::chrono::duration_cast<std::chrono::milliseconds>(now - l.posted).count());
			if (*l.ran) {
				*l.ran = false;
				l.posted = now;
				asio::post(l.loop->io, [ran = l.ran] { *ran = true; });
			}
			char state = '?';
			const auto cpu = cpu_us(*l.loop, state);
			char line[96];
			std::snprintf(line, sizeof line, " {%llu.%u age %llu cpu %llu %c", (unsigned long long)l.node, l.k, (unsigned long long)age,
						  (unsigned long long)((cpu - std::min(cpu, l.cpu)) / 1000), state);
			l.cpu = cpu;
			r += line;
			if (age >= 250) {
				if (state == 'U')
					spindump_.start();
				r += loop_stack(*l.loop);
			}
			r += "}";
		}
		return r;
	}
	const Spindump &spindump() const noexcept { return spindump_; }

  private:
	struct Probed {
		NodeId node;
		std::uint32_t k;
		Loop *loop;
		std::shared_ptr<std::atomic<bool>> ran = std::make_shared<std::atomic<bool>>(true);
		steady::time_point posted{};
		std::uint64_t cpu = 0;
	};
	static std::uint64_t cpu_us(Loop &loop, char &state) { return thread_cpu_us(loop.thread, state); }
	std::vector<Probed> loops_;
	Spindump spindump_;
};
// The kernel's network memory and pages each sample, counters as deltas (macOS): mbuf
// allocations that waited or drained the protocols, the 16 KB clusters active of those created
// and their failed allocations, free pages, threads waiting for one, page-ins, swap-ins and
// decompressions. A write that sleeps in the kernel waits for one of these.
class KernelProbe {
  public:
	KernelProbe() { (void)sample(); }
	std::string sample() {
		std::string r;
#ifdef __APPLE__
		mbstat m{};
		std::size_t n = sizeof m;
		if (::sysctlbyname("kern.ipc.mbstat", &m, &n, nullptr, 0) != 0)
			return r;
		alignas(mb_stat_t) unsigned char buffer[4096];
		n = sizeof buffer;
		const mb_class_stat_t *jumbo = nullptr;
		if (::sysctlbyname("kern.ipc.mb_stat", buffer, &n, nullptr, 0) == 0) {
			const auto *s = reinterpret_cast<const mb_stat_t *>(buffer);
			for (std::uint32_t i = 0; i != s->mbs_cnt && offsetof(mb_stat_t, mbs_class) + (i + 1) * sizeof(mb_class_stat_t) <= n; ++i)
				if (std::strcmp(s->mbs_class[i].mbcl_cname, "16kcl") == 0)
					jumbo = &s->mbs_class[i];
		}
		unsigned wanted = 0;
		n = sizeof wanted;
		(void)::sysctlbyname("vm.page_free_wanted", &wanted, &n, nullptr, 0);
		vm_statistics64_data_t vm{};
		mach_msg_type_number_t count = HOST_VM_INFO64_COUNT;
		(void)host_statistics64(mach_host_self(), HOST_VM_INFO64, host_info64_t(&vm), &count);
		const Counters now{m.m_wait, m.m_drain, jumbo ? jumbo->mbcl_fail_cnt : 0, vm.pageins, vm.swapins, vm.decompressions};
		char line[256];
		std::snprintf(line, sizeof line,
					  " {kern wait +%llu drain +%llu 16kcl %u/%u fail +%llu; vm free %llu MiB wanted %u pageins +%llu swapins +%llu decomp +%llu}",
					  delta(now.wait, last_.wait), delta(now.drain, last_.drain), jumbo ? jumbo->mbcl_active : 0, jumbo ? jumbo->mbcl_total : 0,
					  delta(now.fail, last_.fail), (unsigned long long)vm.free_count * vm_page_size >> 20, wanted, delta(now.pageins, last_.pageins),
					  delta(now.swapins, last_.swapins), delta(now.decompressions, last_.decompressions));
		r = line;
		last_ = now;
#endif
		return r;
	}

  private:
	struct Counters {
		std::uint64_t wait = 0, drain = 0, fail = 0, pageins = 0, swapins = 0, decompressions = 0;
	};
	static unsigned long long delta(std::uint64_t now, std::uint64_t then) { return now - std::min(now, then); }
	Counters last_;
};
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

// Nodes of L loops over one journal host, a Driver per loop, the Drivers' Sends over the
// transport; the membership the transport's per-frame rule reads is the Driver's.
const j::TurnLogOptions turn_options{16 * 1024, 1024, 1, 4, 4096};
j::AdmissionLimits admission{{256u << 20, 8192}, {256 * 1024, 3}, {64u << 20, 4}, 32, 3};
std::atomic<NodeId> cut{0};  // a node whose frames, both ways, every node refuses
bool snapshots = false;      // groups install snapshots (the install case)
std::size_t image_filler = 150'000;  // an image spans three 64 KiB chunks
std::uint64_t image_cap = 1 << 20;   // SnapshotLimits::application_bytes
bool keep_images = false;            // a node keeps the bytes of the image it activates
std::uint64_t snapshot_timeout = 3000;  // a transfer whose frame the cut refused starts over within the case

struct Node;
std::function<void(Node &)> before_start;  // before a Node's transport starts: handlers are set then
struct GroupSink {
	Node *node = nullptr;
	std::uint32_t loop = 0;
	void operator()(GroupId g, Send n);
	void operator()(GroupId g, Committed n);
	void operator()(GroupId g, SendTransfer n);
	void operator()(GroupId g, ValidateImage n);
	void operator()(GroupId g, ActivateImage n);
	void operator()(GroupId g, SnapshotReleased n);
	template <class N> void operator()(GroupId, N &&) {}
};
task::task<void> proposing(Driver<GroupSink> *d, GroupId g, std::string command) {
	auto placed = co_await d->propose(g, std::move(command));
	co_await d->committed(g, placed);
}
task::task<void> changing(Driver<GroupSink> *d, GroupId g, Membership next) {
	auto placed = co_await d->change_membership(g, std::move(next));
	co_await d->committed(g, placed);
}
task::task<void> transferring(Driver<GroupSink> *d, GroupId g, NodeId target) { co_await d->transfer_leadership(g, target); }

// The journal's I/O on the native completion, as detentd runs it (docs/DRIVER.md, Where syncs
// run): a sync runs off the loop and completes on it, so a slow sync holds its groups' Drivers,
// never the connections the loop serves. `longest` is the longest one operation took, in ms;
// `delay` holds the next turn's reaped sync that much longer, as a runner's slow sync.
class TimedNative {
	class SlowQueue {
		std::atomic<std::uint64_t> &delay_;
		j::NativeCompletionQueue queue_;
		std::optional<j::OwnedCompletion> held_;
		steady::time_point release_;

	  public:
		explicit SlowQueue(std::atomic<std::uint64_t> &delay) : delay_(delay) {}
		int notification_descriptor() const noexcept { return queue_.notification_descriptor(); }
		bool submit(const std::shared_ptr<j::IOOperation> &operation) { return queue_.submit(operation); }
		std::optional<j::OwnedCompletion> poll() {
			if (!held_)
				if (held_ = queue_.poll(); held_) {
					const auto &operation = *held_->operation;
					const bool sync = operation.lane() == j::IOLane::Turn && operation.request().kind == j::PrimitiveKind::SyncData;
					release_ = steady::now() + std::chrono::milliseconds(sync ? delay_.exchange(0) : 0);
				}
			if (!held_ || steady::now() < release_)
				return std::nullopt;
			return std::exchange(held_, std::nullopt);
		}
	};

  public:
	std::atomic<std::uint64_t> longest{0}, delay{0};

  private:
	std::shared_ptr<j::AsioCompletionDriver<SlowQueue>> driver_;

  public:
	explicit TimedNative(task::asio_scheduler &scheduler)
		: driver_(std::make_shared<j::AsioCompletionDriver<SlowQueue>>(scheduler, std::make_shared<SlowQueue>(delay))) {}
	task::task<void> run(std::shared_ptr<j::IOOperation> operation, task::cancel_token token = {}) {
		const auto t = steady::now();
		co_await driver_->run(std::move(operation), std::move(token));
		longest = std::max<std::uint64_t>(longest, ms_since(t));
	}
};

struct Node {
	struct PerLoop {
		TimedNative io;
		GroupSink sink;
		std::unique_ptr<Driver<GroupSink>> driver;
		task::cancel_source stop;
		std::atomic<bool> turns_done{false}, driver_done{false};
		explicit PerLoop(task::asio_scheduler &scheduler) : io(scheduler) {}
	};
	Host host;
	std::unique_ptr<j::Host> journal;
	std::vector<std::unique_ptr<PerLoop>> per;
	std::mutex mutex;
	std::map<GroupId, std::vector<std::string>> applied;
	std::map<GroupId, Placement> last;  // each group's last applied index and its term
	std::atomic<int> validations{0}, activations{0};
	std::atomic<std::uint64_t> transfer_frames{0}, transfers_in{0};  // transfer frames sent, and delivered here
	std::atomic<int> transfers_timed_out{0};  // transfers this node abandoned at snapshot_timeout
	std::string activated;  // the image activated last, with keep_images
	std::atomic<std::uint64_t> misplaced{0};  // frames delivered off their group's loop
	std::atomic<bool> hold_apply{false};  // Committed ranges stay out for application, the last in `held`
	std::atomic<Index> held{0};
	std::map<GroupId, Index> recovered;  // each recovered group's state().last as recover returned
	// Each group is founded by `voters`; with none, this node is a joiner (D5).
	Node(NodeId id, std::uint32_t L, std::uint16_t port, std::shared_ptr<j::IO> io, const std::vector<GroupId> &groups,
		 const std::map<NodeId, PeerAddress> &peers, std::vector<NodeId> voters = {1, 2, 3}, HostTransportOptions options = {}, bool quiesce = false)
		: host(id, L, port) {
		options.member_of = [this](GroupId g, NodeId incarnation) -> std::optional<Member> {
			auto s = per[host.transport->loop_of_group(g)]->driver->state(g);
			const Member *m = s ? find_member(s->membership, incarnation) : nullptr;
			return m ? std::optional<Member>(*m) : std::nullopt;
		};
		host.open(peers, options);
		journal = std::make_unique<j::Host>(std::move(io), j::Identity{'N', char('0' + id)}, j::HostOptions{L, turn_options});
		assert(journal->loops() == L);
		for (std::uint32_t k = 0; k != L; ++k) {
			auto p = std::make_unique<PerLoop>(host.loops[k]->scheduler);
			p->sink = {this, k};
			auto ref = task::scheduler_ref::of(host.loops[k]->scheduler);
			p->driver = std::make_unique<Driver<GroupSink>>(Seams{ref, j::completion_ref::of(p->io), *journal, k, id * 31 + k}, p->sink);
			task::spawn(ref, journal->driver(k).run(j::completion_ref::of(p->io), p->stop.token()), [q = p.get()](std::exception_ptr) { q->turns_done = true; });
			task::spawn(ref, p->driver->run(p->stop.token()), [q = p.get()](std::exception_ptr) { q->driver_done = true; });
			host.transport->on_node_gone(k, [this, k](NodeId gone) { per[k]->driver->leader_gone(gone); });
			host.transport->on_deliver(k, [this, k](const Received &r) {
				if (const NodeId c = cut; c && (host.node == c || r.node == c))
					return false;
				if (host.transport->loop_of_group(r.route.group) != k || journal->loop(r.route.group) != k)
					++misplaced;
				if (is_transfer(r)) {
					++transfers_in;
					per[k]->driver->transfer(r.route.group, r.route.source, r.payload);
					return true;
				}
				auto receive = receive_message(r);
				if (!receive)
					return false;
				per[k]->driver->receive(r.route.group, std::move(*receive));
				return true;
			});
			per.push_back(std::move(p));
		}
		if (before_start)
			before_start(*this);
		host.start();
		for (auto g : groups) {
			const auto k = host.transport->loop_of_group(g);
			assert(journal->loop(g) == k);
			auto *driver = per[k]->driver.get();
			std::promise<void> opened;
			auto done = opened.get_future();
			host.post(k, [&, driver, g, k] {
				GroupOptions o;
				o.configuration.local = host.node;
				o.configuration.voters = voters;
				o.configuration.cluster[0] = 'T';
				o.configuration.configuration[0] = 'G';
				o.admission = admission;
				o.scheduling = WorkerLimits{16, 128};
				o.limits.command_bytes = o.limits.rpc_bytes = 4096;  // a full batch fits the 16 KiB segments' turn room
				if (snapshots) {
					o.snapshots = SnapshotLimits{9, image_cap, 2};
					o.limits.log_bytes = 1 << 20;  // a checkpoint's peak, its bundle bound and image, fits the replacement pool
					o.timing.snapshot_timeout = snapshot_timeout;
				}
				o.timing.quiesce = quiesce;
				driver->open(g, std::move(o));
				const bool stored = journal->status(g) == j::GroupStatus::stored;
				auto opening = stored ? driver->recover(g, [this, g](j::ArtifactReader &image) { restore(g, image); })
									  : driver->create(g, j::Identity{'G', char('0' + host.node)});
				// stored once member_of answers for it (host-transport.md, Identity)
				task::spawn(task::scheduler_ref::of(host.loops[k]->scheduler), std::move(opening), [this, g, stored, driver, &opened](std::exception_ptr e) {
					assert(!e && "create or recover");
					if (stored)
						recovered[g] = driver->state(g)->last;
					host.store(g, host.node, Host::test_open());
					opened.set_value();
				});
			});
			done.wait();
		}
	}
	// The application's image: its commands, then a filler; restored, validated and activated.
	static std::string image_of(const std::vector<std::string> &commands) {
		std::string bytes;
		for (auto &c : commands)
			kronuz::journal::put32(bytes, std::uint32_t(c.size())), bytes += c;
		std::string image;
		kronuz::journal::put32(image, std::uint32_t(bytes.size()));
		image += bytes;
		const auto at = image.size();
		image.resize(at + image_filler);
		for (std::size_t i = 0; i != image_filler; ++i)
			image[at + i] = char((i * 2654435761u) >> 13);
		return image;
	}
	static std::string bytes_of(j::ArtifactReader &reader) {
		std::string bytes(std::size_t(reader.descriptor().length), '\0');
		for (std::size_t at = 0; at < bytes.size();)
			at += reader.read_at(at, std::span<char>(bytes.data() + at, std::min<std::size_t>(65536, bytes.size() - at)));
		return bytes;
	}
	static std::optional<std::vector<std::string>> commands_of(j::ArtifactReader &reader) { return commands_of(bytes_of(reader)); }
	static std::optional<std::vector<std::string>> commands_of(const std::string &bytes) {
		std::string_view v(bytes);
		if (v.size() < 4)
			return std::nullopt;
		const auto length = kronuz::journal::get32(v);
		if (v.size() != length + image_filler)
			return std::nullopt;
		v = v.substr(0, length);
		std::vector<std::string> commands;
		while (v.size() >= 4) {
			const auto n = kronuz::journal::get32(v);
			commands.emplace_back(v.substr(0, n));
			v.remove_prefix(n);
		}
		return commands;
	}
	void restore(GroupId g, j::ArtifactReader &image) {
		auto commands = commands_of(image);
		assert(commands);
		std::lock_guard hold(mutex);
		applied[g] = std::move(*commands);
	}
	std::optional<Driver<GroupSink>::GroupState> state(GroupId g) {
		const auto k = host.transport->loop_of_group(g);
		return host.loops[k]->at([&] { return per[k]->driver->state(g); });
	}
	// Runs make(driver)'s task on the group's loop: its error, a timeout's after `limit`, or null.
	template <class F> std::exception_ptr attempt(GroupId g, F make, std::chrono::milliseconds limit = 5s) {
		const auto k = host.transport->loop_of_group(g);
		auto *driver = per[k]->driver.get();
		auto done = std::make_shared<std::promise<std::exception_ptr>>();
		auto result = done->get_future();
		host.post(k, [=, this] {
			task::spawn(task::scheduler_ref::of(host.loops[k]->scheduler), make(driver), [done](std::exception_ptr e) { done->set_value(e); });
		});
		if (result.wait_for(limit) != std::future_status::ready)
			return std::make_exception_ptr(std::runtime_error("timed out"));
		return result.get();
	}
	// Runs make(driver)'s task on the group's loop: false on any error or after `limit`.
	template <class F> bool call(GroupId g, F make, std::chrono::milliseconds limit = 5s) { return !attempt(g, std::move(make), limit); }
	bool propose(GroupId g, std::string command) {
		return call(g, [=](Driver<GroupSink> *d) { return proposing(d, g, command); });
	}
	bool has(GroupId g, const std::string &command) {
		std::lock_guard hold(mutex);
		auto &a = applied[g];
		return std::find(a.begin(), a.end(), command) != a.end();
	}
	// The transport stops, then each Driver, which is destroyed on its loop, then the journal and the loops.
	~Node() {
		host.quiesce();
		for (std::uint32_t k = 0; k != per.size(); ++k) {
			auto &p = *per[k];
			host.loops[k]->at([&] { p.stop.request(task::cancel_reason::shutdown); });
			for (int i = 0; !(p.turns_done && p.driver_done); ++i) {
				assert(i < 2000 && "the Driver stops");
				std::this_thread::sleep_for(5ms);
			}
			host.loops[k]->at([&] { p.driver.reset(); });
		}
		host.loops[0]->at([&] { journal.reset(); });
		host.stop();
	}
};
void GroupSink::operator()(GroupId g, Send n) { send_message(*node->host.transport, loop, g, node->host.node, n.peer, n); }
void GroupSink::operator()(GroupId, SnapshotReleased n) {
	node->transfers_timed_out += n.reason == SnapshotReleaseReason::TimedOut;
}
void GroupSink::operator()(GroupId g, SendTransfer n) {
	++node->transfer_frames;
	// The transport routes by node; each incarnation here is its node.
	send_transfer(*node->host.transport, loop, g, node->host.node, n.peer, n.peer, n.frame);
}
// The application answers on the loop, from the Sink: the calls only queue.
void GroupSink::operator()(GroupId g, ValidateImage n) {
	++node->validations;
	auto commands = Node::commands_of(n.image);
	auto &d = node->per[loop]->driver;
	commands ? d->validated(g, n.token) : d->validation_failed(g, n.token);
}
void GroupSink::operator()(GroupId g, ActivateImage n) {
	++node->activations;
	auto bytes = Node::bytes_of(n.image);
	auto commands = Node::commands_of(bytes);
	auto &d = node->per[loop]->driver;
	if (!commands)
		return d->activation_failed(g, n.token, "an image that does not decode");
	{
		std::lock_guard hold(node->mutex);
		node->applied[g] = std::move(*commands);
		node->last[g] = {n.boundary.term, n.boundary.index};
		if (keep_images)
			node->activated = std::move(bytes);
	}
	d->activated(g, n.token);
}
void GroupSink::operator()(GroupId g, Committed n) {
	Index last = 0;
	{
		std::lock_guard hold(node->mutex);
		for (auto &e : n.entries) {
			if (e.kind == EntryKind::Command)
				node->applied[g].push_back(e.payload);
			last = e.index;
			node->last[g] = {e.term, e.index};
		}
	}
	if (last && node->hold_apply) {
		node->held = last;  // out for application until the test fails it
		return;
	}
	if (last)
		node->host.post(loop, [n = node, k = loop, g, last] {
			if (auto &d = n->per[k]->driver)
				d->applied(g, Applied{last});
		});
}

// Proposes `command` through whichever node leads, until every node in `nodes` applied it.
bool commit_everywhere(std::vector<Node *> nodes, GroupId g, const std::string &command, std::uint64_t limit_ms) {
	const auto start = steady::now();
	bool committed = false;
	while (ms_since(start) < limit_ms) {
		if (!committed)
			for (auto *n : nodes) {
				auto s = n->state(g);
				if (s && s->role == Role::Leader && n->propose(g, command)) {
					committed = true;
					break;
				}
			}
		if (committed && std::all_of(nodes.begin(), nodes.end(), [&](Node *n) { return n->has(g, command); }))
			return true;
		std::this_thread::sleep_for(50ms);
	}
	return false;
}
// Polls `done` every 50 ms for up to `limit_ms`.
template <class F> bool until(F done, std::uint64_t limit_ms) {
	for (const auto start = steady::now(); !done(); std::this_thread::sleep_for(50ms))
		if (ms_since(start) > limit_ms)
			return false;
	return true;
}

// Up to four nodes on fixed ports, each with its own journal directory (under the working
// directory, named for the case) that survives a restart.
struct Cluster {
	std::filesystem::path root;
	std::vector<GroupId> groups;
	std::uint16_t ports[5] = {};
	std::unique_ptr<Node> nodes[5];
	std::function<HostTransportOptions(NodeId)> options_of = [](NodeId) { return HostTransportOptions{}; };
	Cluster(const std::string &name, std::vector<GroupId> ids)
		: root(std::filesystem::current_path() / ("groups-" + name)), groups(std::move(ids)) {
		std::filesystem::remove_all(root);
		asio::io_context io;
		for (NodeId n = 1; n <= 4; ++n) {
			ports[n] = free_port(io, asio::ip::address_v4::loopback());
			std::filesystem::create_directories(directory(n));
			::chmod(directory(n).c_str(), 0700);
		}
	}
	~Cluster() {
		for (auto &n : nodes)
			n.reset();
		std::filesystem::remove_all(root);
	}
	std::filesystem::path directory(NodeId n) const { return root / ("node" + std::to_string(n)); }
	// Starts node `n` with L loops, or restarts it on its journal.
	void start(NodeId n, std::uint32_t L, std::vector<NodeId> voters = {1, 2, 3}, bool quiesce = false) {
		nodes[n].reset();
		std::map<NodeId, PeerAddress> peers;
		for (NodeId m = 1; m <= 4; ++m)
			if (m != n)
				peers[m] = {"127.0.0.1", ports[m]};
		nodes[n] = std::make_unique<Node>(n, L, ports[n], std::make_shared<j::PosixIO>(directory(n), full_flush), groups, peers, std::move(voters),
										  options_of(n), quiesce);
	}
	std::vector<Node *> of(std::initializer_list<NodeId> ids) {
		std::vector<Node *> r;
		for (auto id : ids)
			r.push_back(nodes[id].get());
		return r;
	}
	// The node among `ids` that leads `g` in the highest term, or 0.
	NodeId leader(std::initializer_list<NodeId> ids, GroupId g) {
		NodeId best = 0;
		Term term = 0;
		for (auto id : ids)
			if (auto s = nodes[id]->state(g); s && s->role == Role::Leader && s->term >= term)
				best = id, term = s->term;
		return best;
	}
	Membership membership(NodeId n, GroupId g) {
		auto s = nodes[n]->state(g);
		assert(s);
		return s->membership;
	}
};

// A3 of transport-groups: three nodes of 2 loops; two groups elect and commit, the first
// group's leader restarts, and both commit again.
void driver() {
	const std::vector<GroupId> groups{groups_on(2, 0, 1)[0], groups_on(2, 1, 1)[0]};  // one on each loop
	Cluster c("driver", groups);
	for (NodeId n = 1; n <= 3; ++n)
		c.start(n, 2);
	auto all = c.of({1, 2, 3});
	for (auto g : groups) {
		step("driver: group " + std::to_string(g) + " elects and commits");
		const bool ok = commit_everywhere(all, g, "before-" + std::to_string(g), 30'000);
		std::printf("driver: group %llu elected and committed on all three nodes: %s\n", (unsigned long long)g, ok ? "yes" : "NO");
		assert(ok);
	}
	NodeId restarted = c.leader({1, 2, 3}, groups[0]);
	restarted = restarted ? restarted : 1;
	std::map<GroupId, Index> ended;  // each group's log end on that node as it stops
	for (auto g : groups)
		ended[g] = c.nodes[restarted]->state(g)->last;
	step("driver: node " + std::to_string(restarted) + " restarts");
	c.start(restarted, 2);
	// strata reads state().last as the recovered log end the moment recover returns.
	for (auto g : groups) {
		std::printf("driver: group %llu's log ended at %llu on node %llu; recover returned with last %llu\n", (unsigned long long)g,
					(unsigned long long)ended[g], (unsigned long long)restarted, (unsigned long long)c.nodes[restarted]->recovered.at(g));
		assert(ended[g] && c.nodes[restarted]->recovered.at(g) == ended[g]);
	}
	all = c.of({1, 2, 3});
	for (auto g : groups) {
		step("driver: group " + std::to_string(g) + " commits again");
		const bool ok = commit_everywhere(all, g, "after-" + std::to_string(g), 30'000);
		auto s = c.nodes[restarted]->state(g);
		std::printf("driver: after node %llu's restart (group %llu's leader), group %llu committed on all three: %s (node %llu term %llu, committed %llu)\n",
					(unsigned long long)restarted, (unsigned long long)groups[0], (unsigned long long)g, ok ? "yes" : "NO",
					(unsigned long long)restarted, s ? (unsigned long long)s->term : 0ull, s ? (unsigned long long)s->committed : 0ull);
		assert(ok);
	}
}

// A checkpoint of what node `n`'s application applied, once its group acknowledged all of it.
task::task<void> checkpointing(Driver<GroupSink> *d, GroupId g, Placement at, std::string image) {
	struct Capture {
		std::string image;
		std::size_t at = 0;
		Placement through;
		CaptureMetadata metadata() const { return {0, through.index, through.term, 0}; }
		std::size_t read(std::span<char> out) {
			const auto n = std::min(out.size(), image.size() - at);
			std::copy_n(image.data() + at, n, out.data());
			at += n;
			return n;
		}
	};
	co_await d->checkpoint(g, image_cap, Capture{std::move(image), 0, at});
}
bool checkpoint(Node &n, GroupId g) {
	Placement at;
	std::string image;
	{
		std::lock_guard hold(n.mutex);
		at = n.last[g];
		image = Node::image_of(n.applied[g]);
	}
	if (!until([&] { auto s = n.state(g); return s && s->applied >= at.index; }, 10'000))
		return false;
	auto e = n.attempt(g, [g, at, image](Driver<GroupSink> *d) { return checkpointing(d, g, at, image); }, image_filler > (std::size_t{1} << 20) ? 60s : 10s);  // a 64 MiB image: 1,024 chunks
	if (e) {
		try {
			std::rethrow_exception(e);
		} catch (const std::exception &x) {
			std::printf("install: node %llu's checkpoint at %llu failed: %s\n", (unsigned long long)n.host.node, (unsigned long long)at.index, x.what());
		}
	}
	return !e;
}

// consensus-driver-install A1 over the host transport: node 3 is cut off while 1 and 2 commit
// and checkpoint; healed, it installs the leader's image and applies entries past its boundary.
void install() {
	snapshots = true;
	const GroupId g = groups_on(2, 1, 1)[0];
	Cluster c("install", {g});
	for (NodeId n = 1; n <= 3; ++n)
		c.start(n, 2);
	step("install: the group elects and commits");
	bool ok = commit_everywhere(c.of({1, 2, 3}), g, "a", 60'000);
	step("install: node 3 is cut off; 1 and 2 commit and checkpoint");
	cut = 3;
	for (int k = 0; ok && k < 12; ++k)
		ok = commit_everywhere(c.of({1, 2}), g, "b" + std::to_string(k), 30'000);
	ok = ok && checkpoint(*c.nodes[1], g) && checkpoint(*c.nodes[2], g);
	const auto behind = c.nodes[3]->state(g)->applied;
	const auto boundary = c.nodes[c.leader({1, 2}, g)]->state(g)->applied;
	step("install: the cut heals; node 3 installs");
	cut = 0;
	ok = ok && commit_everywhere(c.of({1, 2, 3}), g, "c", 60'000);
	auto s = c.nodes[3]->state(g);
	std::vector<std::string> three, leader;
	{
		std::lock_guard hold(c.nodes[3]->mutex);
		three = c.nodes[3]->applied[g];
	}
	{
		auto &l = *c.nodes[c.leader({1, 2, 3}, g)];
		std::lock_guard hold(l.mutex);
		leader = l.applied[g];
	}
	const auto frames = c.nodes[1]->transfer_frames + c.nodes[2]->transfer_frames + c.nodes[3]->transfer_frames;
	std::printf("install: node 3 at %llu behind the checkpoint at %llu installed it (%d validations, %d activations, %llu transfer frames) and applied past it: %s (applied %llu, state equal to the leader's: %d)\n",
				(unsigned long long)behind, (unsigned long long)boundary, c.nodes[3]->validations.load(), c.nodes[3]->activations.load(),
				(unsigned long long)frames, ok ? "yes" : "NO", s ? (unsigned long long)s->applied : 0ull, int(three == leader));
	for (NodeId id = 1; id <= 3; ++id) {
		auto &n = *c.nodes[id];
		std::uint64_t refused = 0, unopened = 0, dropped = 0, malformed = 0;
		for (std::uint32_t k = 0; k != n.host.loops.size(); ++k) {
			const auto &t = n.host.transport->stats(k);
			refused += t.refused, unopened += t.unopened, dropped += t.dropped, malformed += t.malformed;
		}
		const auto k = n.host.transport->loop_of_group(g);
		const auto lost = n.host.loops[k]->at([&] { return n.per[k]->driver->dropped(g); });
		std::printf("install: node %llu: %llu transfer frames sent; the transport refused %llu, unopened %llu, dropped %llu, malformed %llu; the Driver dropped %llu\n",
					(unsigned long long)id, (unsigned long long)n.transfer_frames.load(), (unsigned long long)refused, (unsigned long long)unopened,
					(unsigned long long)dropped, (unsigned long long)malformed, (unsigned long long)lost);
	}
	assert(ok && behind < boundary && c.nodes[3]->activations == 1 && s && s->applied > boundary && three == leader && frames >= 6);
}

// consensus-rotate C11 (and N14 with `hold_reads`): install's transfer, of a 64 MiB image, with a
// call from the leader to node 3 held on their Bulk link, across a rotating reload at the leader
// or at node 3 (`at_receiver`) mid-transfer.
std::uint64_t sum_of(Node &n, std::atomic<std::uint64_t> HostTransportStats::*counter) {
	std::uint64_t sum = 0;
	for (std::uint32_t k = 0; k != n.host.loops.size(); ++k)
		sum += n.host.transport->stats(k).*counter;
	return sum;
}
void rotate_install(const char *name, bool at_receiver, bool hold_reads) {
	snapshots = keep_images = true;
	snapshot_timeout = 3'000;  // counts from the last chunk: a 64 MiB transfer under sanitizers outlasts it and still completes
	image_filler = std::size_t{64} << 20;
	image_cap = std::uint64_t{80} << 20;
	admission.replacement_pool = {std::uint64_t{160} << 20, 4};  // the 64 MiB image's checkpoint
	constexpr rpc::MethodId held_method = 10, echo_method = 11;
	const GroupId g = groups_on(2, 1, 1)[0];
	// Node 3's handlers and reading hook run on its loops from its construction to its
	// destruction, so what they reach is declared before the Cluster, and node 3 is the Node
	// before_start passes them (`c.nodes[3]` is null in both windows).
	std::mutex held_mutex;
	std::optional<RpcCall> held_call;  // at node 3, read and not answered
	std::string held_request;
	std::atomic<Node *> held_node{nullptr};
	// N14 (make-before-break): from the rotate on, node 3's Bulk connections made before it read
	// nothing until its replacement link is established (D4's event) and 200 ms more, at most 2 s
	// (under snapshot_timeout), so the leader's frames in flight on the old link are still unread
	// while both links are up. `old` is every connection handshaken before the arming.
	std::mutex old_mutex;
	std::set<const Connection *> old;
	std::atomic<int> hold_loop{-1};
	std::atomic<std::uint64_t> established_at_arm{0};
	std::atomic<bool> reads_armed{false}, reads_held{false}, replaced{false};
	std::atomic<int> held_connections{0};
	std::atomic<long long> replaced_ms{-1}, released_ms{-1};
	std::atomic<steady::time_point> armed_at{};
	Cluster c(name, {g});
	before_start = [&](Node &n) {
		if (n.host.node != 3)
			return;
		held_node = &n;
		auto &t = *n.host.transport;
		t.handle(held_method, [&](RpcCall call, const rpc::Incoming &) -> std::optional<rpc::Events> {
			auto request = std::make_shared<std::string>();
			rpc::Events e;
			e.body = [&, call, request](std::string_view bytes, bool end) {
				request->append(bytes);
				t.consume(call, bytes.size());
				if (!end)
					return;
				std::lock_guard hold(held_mutex);
				held_call = call;
				held_request = *request;
			};
			return e;
		});
		t.handle(echo_method, [&t](RpcCall call, const rpc::Incoming &) -> std::optional<rpc::Events> {
			auto request = std::make_shared<std::string>();
			rpc::Events e;
			e.body = [&t, call, request](std::string_view bytes, bool end) {
				request->append(bytes);
				t.consume(call, bytes.size());
				if (!end)
					return;
				t.total(call, request->size());
				t.write(call, *request, true);
			};
			return e;
		});
	};
	c.options_of = [&](NodeId n) {
		HostTransportOptions o;
		if (!hold_reads || n != 3)
			return o;
		o.links.connection.handshaken = [&](const Connection &connection) -> task::task<void> {
			std::lock_guard hold(old_mutex);
			if (reads_armed)
				old.erase(&connection);  // a new connection, maybe at a gone one's address
			else
				old.insert(&connection);
			co_return;
		};
		o.links.connection.reading = [&](const Connection &connection) -> task::task<void> {
			Node *node = held_node.load();
			const int k = hold_loop.load();
			if (!node || k < 0 || !reads_armed)
				co_return;
			auto &three = *node;
			if (std::this_thread::get_id() != three.host.loops[k]->thread.get_id())
				co_return;
			{
				std::lock_guard hold(old_mutex);
				if (!old.count(&connection))
					co_return;
			}
			reads_held = true;
			++held_connections;
			const auto &links = three.host.transport->link_stats(std::uint32_t(k));
			while (reads_armed) {
				const auto now = (long long)ms_since(armed_at.load());
				if (!replaced && links.established > established_at_arm) {
					replaced_ms = now;
					replaced = true;
				}
				if ((replaced && now >= replaced_ms + 200) || now >= 2000) {
					released_ms = now;
					reads_armed = false;
					break;
				}
				late_deadline wait(task::scheduler_ref::of(three.host.loops[k]->scheduler), 5ms);
				co_await wait.wait();
			}
		};
		return o;
	};
	for (NodeId n = 1; n <= 3; ++n)
		c.start(n, 2);
	step(std::string(name) + ": the group elects and commits; node 3 is cut off while 1 and 2 checkpoint");
	bool ok = commit_everywhere(c.of({1, 2, 3}), g, "a", 60'000);
	cut = 3;
	for (int k = 0; ok && k < 4; ++k)
		ok = commit_everywhere(c.of({1, 2}), g, "b" + std::to_string(k), 30'000);
	ok = ok && checkpoint(*c.nodes[1], g) && checkpoint(*c.nodes[2], g);
	const NodeId l = c.leader({1, 2}, g);
	assert(ok && l);
	auto &leader = *c.nodes[l], &three = *c.nodes[3];
	std::string image;
	{
		std::lock_guard hold(leader.mutex);
		image = Node::image_of(leader.applied[g]);
	}
	Term cut_terms[4] = {};
	for (NodeId n = 1; n <= 3; ++n)
		cut_terms[n] = c.nodes[n]->state(g)->term;
	step(std::string(name) + ": the cut heals (leader " + std::to_string(l) + ", terms " + std::to_string(cut_terms[1]) + " " + std::to_string(cut_terms[2]) + " " +
		 std::to_string(cut_terms[3]) + "); node 3 installs, and a rotate lands mid-transfer");
	const auto refused_before = sum_of(three, &HostTransportStats::refused), malformed_before = sum_of(three, &HostTransportStats::malformed);
	cut = 0;
	const bool started = until([&] { return three.transfers_in >= 64; }, 30'000);
	// The held call, leader to node 3 on Bulk.
	auto done = std::make_shared<std::promise<rpc::Status>>();
	auto answer = done->get_future();
	auto body = std::make_shared<std::string>();
	const auto kl = leader.host.transport->bulk_loop_of_node(3), k3 = three.host.transport->bulk_loop_of_node(l);
	leader.host.loops[kl]->at([&] {
		rpc::Events e;
		auto call = std::make_shared<RpcCall>();
		auto *t = leader.host.transport.get();
		e.body = [t, call, body](std::string_view bytes, bool) {
			body->append(bytes);
			t->consume(*call, bytes.size());
		};
		e.done = [done](const rpc::Status &status) { done->set_value(status); };
		*call = t->call(3, held_method, {.deadline = rpc::Clock::now() + 60s, .total = 4096}, std::string(4096, 'h'), std::move(e));
		return 0;
	});
	const bool holding = until([&] { std::lock_guard hold(held_mutex); return held_call.has_value(); }, 10'000);
	// Across the rotation: node 3 has taken the leader's term with its transfer, whatever
	// election 1 and 2 held while it was cut off.
	const Term term = leader.state(g)->term;
	const bool joined = until([&] { return three.state(g)->term == term; }, 10'000);
	Term terms[4] = {};
	for (NodeId n = 1; n <= 3; ++n)
		terms[n] = c.nodes[n]->state(g)->term;
	auto &rotating = at_receiver ? three : leader;
	const auto frames_at_rotate = three.transfers_in.load();
	if (hold_reads) {
		hold_loop = int(k3);
		established_at_arm = three.host.loops[k3]->at([&] { return three.host.transport->link_stats(k3).established; });
		armed_at = steady::now();
		reads_armed = true;
	}
	auto applied = std::make_shared<std::atomic<int>>(0);
	rotating.host.transport->reload(context(names[rotating.host.node]), {.rotate = true, .drain_by = 30s, .applied = [applied] { ++*applied; }});
	const bool rotated = until([&] { return applied->load() == 1; }, 5000);
	std::this_thread::sleep_for(200ms);
	three.host.loops[k3]->at([&] {
		std::lock_guard hold(held_mutex);
		three.host.transport->total(*held_call, held_request.size());
		three.host.transport->write(*held_call, held_request, true);
		return 0;
	});
	const bool answered = answer.wait_for(30s) == std::future_status::ready;
	const auto status = answered ? answer.get() : rpc::Status{rpc::Outcome::timed_out};
	// A call placed while node 3's old reads are held goes on the replacement.
	rpc::Status echoed{rpc::Outcome::ok};
	if (hold_reads && until([&] { return reads_held.load(); }, 5000)) {
		auto echo = std::make_shared<std::promise<rpc::Status>>();
		auto echo_answer = echo->get_future();
		leader.host.loops[kl]->at([&] {
			rpc::Events e;
			auto call = std::make_shared<RpcCall>();
			auto *t = leader.host.transport.get();
			e.body = [t, call](std::string_view bytes, bool) { t->consume(*call, bytes.size()); };
			e.done = [echo](const rpc::Status &s) { echo->set_value(s); };
			*call = t->call(3, echo_method, {.deadline = rpc::Clock::now() + 30s, .total = 16}, std::string(16, 'e'), std::move(e));
			return 0;
		});
		echoed = echo_answer.wait_for(30s) == std::future_status::ready ? echo_answer.get() : rpc::Status{rpc::Outcome::timed_out};
	}
	const bool installed = until([&] { return three.activations.load() >= 1; }, 60'000);
	ok = ok && started && holding && joined && rotated && installed && commit_everywhere(c.of({1, 2, 3}), g, "c", 60'000);
	std::string activated;
	{
		std::lock_guard hold(three.mutex);
		activated = three.activated;
	}
	Term after[4] = {};
	for (NodeId n = 1; n <= 3; ++n)
		after[n] = c.nodes[n]->state(g)->term;
	const auto refused = sum_of(three, &HostTransportStats::refused) - refused_before, malformed = sum_of(three, &HostTransportStats::malformed) - malformed_before;
	std::printf("%s: leader %llu; the rotate at node %llu landed after %llu of %llu transfer frames; node %llu rotated %llu links; "
				"sent %llu delivered %llu; refused %llu malformed %llu at node 3; activations %d, image %zu bytes, byte-equal %d; "
				"terms %llu %llu %llu -> %llu %llu %llu; transfers timed out %d; the held call %d (%zu bytes), the echo %d%s\n",
				name, (unsigned long long)l, (unsigned long long)rotating.host.node, (unsigned long long)frames_at_rotate,
				(unsigned long long)leader.transfer_frames.load(), (unsigned long long)rotating.host.node,
				(unsigned long long)sum_of(rotating, &HostTransportStats::rotated), (unsigned long long)leader.transfer_frames.load(),
				(unsigned long long)three.transfers_in.load(), (unsigned long long)refused, (unsigned long long)malformed,
				three.activations.load(), activated.size(), int(activated == image), (unsigned long long)terms[1], (unsigned long long)terms[2],
				(unsigned long long)terms[3], (unsigned long long)after[1], (unsigned long long)after[2], (unsigned long long)after[3],
				leader.transfers_timed_out.load(), int(status.outcome), body->size(), int(echoed.outcome),
				hold_reads ? (std::string("; reads held on ") + std::to_string(held_connections.load()) + " old connection(s), the replacement up at " +
							  std::to_string(replaced_ms.load()) + " ms, released at " + std::to_string(released_ms.load()) + " ms")
								 .c_str()
						   : "");
	assert(ok && "the transfer started, the call held, the rotate applied and the install completed");
	assert(activated == image && three.activations == 1 && "the image activated is the leader's, byte for byte");
	assert(leader.transfer_frames == three.transfers_in && "every transfer frame sent is delivered once");
	assert(leader.transfers_timed_out == 0 && "the transfer never waits for its own timeout");
	assert(refused == 0 && malformed == 0);
	assert(terms[1] == after[1] && terms[2] == after[2] && terms[3] == after[3] && "no node's term changes");
	assert(status.outcome == rpc::Outcome::ok && *body == std::string(4096, 'h') && "the held call is answered ok");
	assert(echoed.outcome == rpc::Outcome::ok && "the call placed during the held reads is answered ok");
	assert(sum_of(rotating, &HostTransportStats::rotated) >= 2 && "its Bulk and Control links moved");
	assert((!hold_reads || (reads_held && replaced)) && "node 3's old reads were held until its replacement link was up");
	before_start = {};
	keep_images = false;
	snapshot_timeout = 3000;
}

// Quiescence A2: three nodes of 2 loops, groups at rest arm no timer; the leaders' node stops,
// and the transport's node-pair detector (its Control connection's end) raises LeaderGone at
// every group following a leader there, which elect within their timeout and commit again.
void quiescent() {
	const std::vector<GroupId> groups{groups_on(2, 0, 1)[0], groups_on(2, 1, 1)[0]};
	Cluster c("quiescent", groups);
	for (NodeId n = 1; n <= 3; ++n)
		c.start(n, 2, {1, 2, 3}, true);
	auto all = c.of({1, 2, 3});
	for (auto g : groups) {
		step("quiescent: group " + std::to_string(g) + " elects and commits");
		const bool ok = commit_everywhere(all, g, "before-" + std::to_string(g), 30'000);
		std::printf("quiescent: group %llu committed on all three nodes: %s\n", (unsigned long long)g, ok ? "yes" : "NO");
		assert(ok);
	}
	// Both groups led from one node, so its stop leaves every group leaderless.
	step("quiescent: both groups led from one node");
	NodeId gone = c.leader({1, 2, 3}, groups[0]);
	for (int tries = 0; c.leader({1, 2, 3}, groups[1]) != gone && tries < 20; ++tries) {
		const NodeId from = c.leader({1, 2, 3}, groups[1]);
		if (from)
			c.nodes[from]->call(groups[1], [g = groups[1], gone](Driver<GroupSink> *d) { return transferring(d, g, gone); }, 5s);
		std::this_thread::sleep_for(100ms);
	}
	assert(gone && c.leader({1, 2, 3}, groups[1]) == gone);
	step("quiescent: every replica rests");
	const bool rested = until([&] {
		for (NodeId n = 1; n <= 3; ++n)
			for (auto g : groups)
				if (auto s = c.nodes[n]->state(g); !s || !s->resting)
					return false;
		return true;
	}, 10'000);
	std::printf("quiescent: every replica of both groups at rest: %s\n", rested ? "yes" : "NO");
	assert(rested);
	std::map<GroupId, Term> terms;
	for (auto g : groups)
		terms[g] = c.nodes[gone]->state(g)->term;
	// At rest nothing elects: a follower's election timer does not run.
	std::this_thread::sleep_for(3s);
	for (auto g : groups)
		for (NodeId n = 1; n <= 3; ++n) {
			auto s = c.nodes[n]->state(g);
			assert(s && s->term == terms[g] && s->resting && "nothing moves at rest past an election timeout");
		}
	step("quiescent: node " + std::to_string(gone) + " stops");
	std::vector<NodeId> rest;
	for (NodeId n = 1; n <= 3; ++n)
		if (n != gone)
			rest.push_back(n);
	const auto stopped = steady::now();
	c.nodes[gone].reset();
	for (auto g : groups) {
		const bool elected = until([&] {
			for (auto n : rest)
				if (auto s = c.nodes[n]->state(g); s && s->role == Role::Leader && s->term > terms[g])
					return true;
			return false;
		}, 10'000);
		std::printf("quiescent: group %llu elected a new leader %llu ms after node %llu stopped: %s\n", (unsigned long long)g,
					(unsigned long long)ms_since(stopped), (unsigned long long)gone, elected ? "yes" : "NO");
		assert(elected);
		// Election timeout (2 s here) and a round, plus the stop itself and this poll.
		assert(ms_since(stopped) < 5'000 && "within the election timeout");
	}
	std::uint64_t reported = 0;
	for (auto n : rest)
		for (std::uint32_t k = 0; k != 2; ++k)
			reported += c.nodes[n]->host.transport->stats(k).gone;
	std::printf("quiescent: node-gone reports on the other two hosts' loops: %llu\n", (unsigned long long)reported);
	auto two = c.of({rest[0], rest[1]});
	for (auto g : groups) {
		step("quiescent: group " + std::to_string(g) + " commits on the other two");
		const bool ok = commit_everywhere(two, g, "after-" + std::to_string(g), 30'000);
		std::printf("quiescent: group %llu committed on the other two: %s\n", (unsigned long long)g, ok ? "yes" : "NO");
		assert(ok);
	}
}

// Quiescence: the leader's group fences at rest while its node stays up, so no node-pair report
// fires; its Driver sends Gone, and the followers elect within their timeout.
void quiescent_fence() {
	const GroupId g = groups_on(2, 0, 1)[0];
	Cluster c("quiescent-fence", {g});
	for (NodeId n = 1; n <= 3; ++n)
		c.start(n, 2, {1, 2, 3}, true);
	step("quiescent fence: the group elects, commits and rests");
	const bool ok = commit_everywhere(c.of({1, 2, 3}), g, "before", 30'000);
	assert(ok);
	const bool rested = until([&] {
		for (NodeId n = 1; n <= 3; ++n)
			if (auto s = c.nodes[n]->state(g); !s || !s->resting)
				return false;
		return true;
	}, 10'000);
	std::printf("quiescent fence: every replica at rest: %s\n", rested ? "yes" : "NO");
	assert(rested);
	const NodeId leader = c.leader({1, 2, 3}, g);
	const auto at = c.nodes[leader]->state(g);
	assert(leader && at);
	// The leader's application holds a command out, the followers apply it and rest, then the
	// leader's application fails at it: its group fences.
	step("quiescent fence: node " + std::to_string(leader) + "'s application holds a command, the followers rest");
	auto &node = *c.nodes[leader];
	const auto k = node.host.transport->loop_of_group(g);
	node.hold_apply = true;
	node.host.post(k, [&node, k, g] { task::spawn(task::scheduler_ref::of(node.host.loops[k]->scheduler), proposing(node.per[k]->driver.get(), g, "held"), [](std::exception_ptr) {}); });
	const bool held = until([&] {
		if (!node.held)
			return false;
		for (NodeId n = 1; n <= 3; ++n)
			if (n != leader)
				if (auto s = c.nodes[n]->state(g); !c.nodes[n]->has(g, "held") || !s || !s->resting)
					return false;
		return true;
	}, 10'000);
	std::printf("quiescent fence: the followers applied the held command and rest: %s\n", held ? "yes" : "NO");
	assert(held);
	step("quiescent fence: the leader's group fences on node " + std::to_string(leader));
	const auto fenced = steady::now();
	node.host.post(k, [&node, k, g, through = Index(node.held)] { node.per[k]->driver->application_failed(g, through, "the test fails the application"); });
	const bool elected = until([&] {
		for (NodeId n = 1; n <= 3; ++n)
			if (auto s = n == leader ? std::nullopt : c.nodes[n]->state(g); s && s->role == Role::Leader && s->term > at->term)
				return true;
		return false;
	}, 10'000);
	std::uint64_t reported = 0;
	for (NodeId n = 1; n <= 3; ++n)
		for (std::uint32_t l = 0; l != 2; ++l)
			reported += c.nodes[n]->host.transport->stats(l).gone;
	std::printf("quiescent fence: a follower elected %llu ms after the fence: %s; node-gone reports %llu\n", (unsigned long long)ms_since(fenced),
				elected ? "yes" : "NO", (unsigned long long)reported);
	assert(elected && "Gone elects without a node-pair report");
	assert(reported == 0 && "the leader's node stayed up");
	assert(ms_since(fenced) < 5'000 && "within the election timeout");
}

Membership with_learner(Membership m, NodeId incarnation) {
	m.members.push_back({incarnation, incarnation, MemberRole::Learner});
	m.next_incarnation = std::max(m.next_incarnation, incarnation + 1);
	return m;
}
Membership promoted(Membership m, NodeId incarnation) {
	for (auto &x : m.members)
		if (x.incarnation == incarnation)
			x.role = MemberRole::Voter;
	return m;
}
// Adds incarnation 4 (on node 4, a joiner) as a learner through `leader`, waits until it applied
// `seen`, then promotes it: false, naming the step, when one fails.
bool add_voter_4(Cluster &c, NodeId leader, GroupId g, const std::string &seen, const char *name) {
	step(std::string(name) + ": node " + std::to_string(leader) + " adds incarnation 4 as a learner");
	if (!c.nodes[leader]->call(g, [g, m = with_learner(c.membership(leader, g), 4)](Driver<GroupSink> *d) { return changing(d, g, m); }, 10s))
		return std::printf("%s: adding learner 4 did not commit\n", name), false;
	step(std::string(name) + ": learner 4 catches up");
	if (!until([&] { return c.nodes[4]->has(g, seen); }, 30'000)) {
		auto s = c.nodes[4]->state(g);
		const auto &t = c.nodes[4]->host.transport;
		std::uint64_t spoofed = 0, unopened = 0;
		for (std::uint32_t k = 0; k != c.nodes[4]->host.loops.size(); ++k)
			spoofed += t->stats(k).spoofed, unopened += t->stats(k).unopened;
		return std::printf("%s: learner 4 never caught up (committed %llu, members %zu, spoofed %llu, unopened %llu)\n", name,
						   s ? (unsigned long long)s->committed : 0ull, s ? s->membership.members.size() : 0, (unsigned long long)spoofed,
						   (unsigned long long)unopened),
			   false;
	}
	// D3 (c) refuses the promotion as NotReady until the leader hears 4 matched its commit index,
	// which can trail 4 applying `seen` (the learner's own entry commits after it): retry only that.
	step(std::string(name) + ": incarnation 4 promoted");
	const auto start = steady::now();
	for (int not_ready = 0;; ++not_ready) {
		auto e = c.nodes[leader]->attempt(g, [g, m = promoted(c.membership(leader, g), 4)](Driver<GroupSink> *d) { return changing(d, g, m); }, 10s);
		if (!e)
			return std::printf("%s: 4 promoted after %d NotReady refusals\n", name, not_ready), true;
		int why = -1;
		try {
			std::rethrow_exception(e);
		} catch (const rejected &r) {
			why = int(r.reason);
		} catch (...) {
		}
		if (why != int(RejectReason::NotReady) || ms_since(start) >= 10'000)
			return std::printf("%s: promoting 4 did not commit (reject reason %d, -1 for none; %d NotReady before it)\n", name, why, not_ready), false;
		std::this_thread::sleep_for(10ms);
	}
}

std::uint64_t misplaced(Cluster &c) {
	std::uint64_t sum = 0;
	for (auto &n : c.nodes)
		sum += n ? n->misplaced.load() : 0;
	return sum;
}

// frame_admission's joiner: incarnation 4 on node 4 starts with an empty membership, so nothing
// it knows names its leader; it catches up as a learner over connections the group's voters
// share, is promoted, and commits with the others (async-drivers X1, Y4).
void joiner() {
	const GroupId g = groups_on(2, 1, 1)[0];
	Cluster c("joiner", {g});
	for (NodeId n = 1; n <= 3; ++n)
		c.start(n, 2);
	c.start(4, 2, {});
	step("joiner: the group elects and commits");
	bool ok = commit_everywhere(c.of({1, 2, 3}), g, "a", 60'000);
	const NodeId leader = c.leader({1, 2, 3}, g);
	ok = ok && leader && add_voter_4(c, leader, g, "a", "joiner");
	step("joiner: the four commit");
	ok = ok && commit_everywhere(c.of({1, 2, 3, 4}), g, "b", 60'000);
	auto s = c.nodes[4]->state(g);
	const bool votes = s && votes_in(s->membership, 4);
	std::printf("joiner: learner 4 caught up from leader %llu, was promoted and commits with the others: %s (votes %d, committed %llu, members %zu, misplaced %llu)\n",
				(unsigned long long)leader, ok ? "yes" : "NO", int(votes), s ? (unsigned long long)s->committed : 0ull,
				s ? s->membership.members.size() : 0, (unsigned long long)misplaced(c));
	assert(ok && votes && !misplaced(c));
}

// frame_admission's lagging follower: node 3 is cut off while incarnation 4 joins, is promoted
// and takes over by transfer, so 3's membership never names 4; once the cut heals, 3 catches up
// from leader 4.
void lagging() {
	const GroupId g = groups_on(2, 0, 1)[0];
	Cluster c("lagging", {g});
	for (NodeId n = 1; n <= 3; ++n)
		c.start(n, 2);
	c.start(4, 2, {});
	step("lagging: the group elects and commits");
	bool ok = commit_everywhere(c.of({1, 2, 3}), g, "a", 60'000);
	step("lagging: node 3 is cut off");
	cut = 3;
	ok = ok && commit_everywhere(c.of({1, 2}), g, "a2", 60'000);
	const NodeId leader = c.leader({1, 2}, g);
	ok = ok && leader && add_voter_4(c, leader, g, "a2", "lagging");
	step("lagging: leadership moves to 4");
	ok = ok && c.nodes[leader]->call(g, [g](Driver<GroupSink> *d) { return transferring(d, g, 4); }, 10s) &&
		 until([&] { return c.leader({1, 2, 4}, g) == 4; }, 10'000);
	const bool unnamed = !find_member(c.membership(3, g), 4);
	const auto lag = c.nodes[3]->state(g)->committed;
	step("lagging: the cut heals");
	cut = 0;
	ok = ok && commit_everywhere(c.of({1, 2, 3, 4}), g, "b", 60'000);
	const NodeId after = c.leader({1, 2, 3, 4}, g);
	auto s = c.nodes[3]->state(g);
	const bool named = votes_in(s->membership, 4);
	std::printf("lagging: node 3 missed 4's addition (4 unnamed in its membership: %d, committed %llu), then caught up from leader %llu: %s (committed %llu, 4 votes in its membership: %d, misplaced %llu)\n",
				int(unnamed), (unsigned long long)lag, (unsigned long long)after, ok ? "yes" : "NO", (unsigned long long)s->committed,
				int(named), (unsigned long long)misplaced(c));
	assert(ok && unnamed && named && !misplaced(c));
}

// A2: node 1 runs 2 loops, then restarts on its journal with 3. The journal re-partitions, the
// transport places each group by the same slot rule, and every group commits on all three with
// node 1 receiving each group's frames on its new loop.
void relayout() {
	std::vector<GroupId> groups, moving;
	for (GroupId g = 1000, staying = 0; moving.size() < 2 || staying < 2; ++g) {
		const auto slot = j::host_detail::slot(g);
		const bool moves = j::host_detail::loop(slot, 2) != j::host_detail::loop(slot, 3);
		if (moves ? moving.size() < 2 : staying < 2) {
			groups.push_back(g);
			moves ? moving.push_back(g) : void(++staying);
		}
	}
	Cluster c("relayout", groups);
	for (NodeId n = 1; n <= 3; ++n)
		c.start(n, 2);
	for (auto g : groups) {
		step("relayout: group " + std::to_string(g) + " commits on 2 loops");
		const bool committed = commit_everywhere(c.of({1, 2, 3}), g, "before", 60'000);
		assert(committed);
	}
	step("relayout: node 1 restarts with 3 loops");
	c.start(1, 3);
	auto &one = *c.nodes[1];
	assert(one.journal->loops() == 3 && one.host.transport->loops() == 3);
	bool ok = true;
	for (auto g : groups) {
		step("relayout: group " + std::to_string(g) + " commits with node 1 on 3 loops");
		const auto k = one.host.transport->loop_of_group(g);
		const bool committed = commit_everywhere(c.of({1, 2, 3}), g, "after", 60'000);
		const auto s = one.state(g);
		std::printf("relayout: group %llu on loop %u of 2, then %u of 3 (journal: %u), %s; committed on all three: %s (node 1 term %llu, committed %llu)\n",
					(unsigned long long)g, j::host_detail::loop(j::host_detail::slot(g), 2), k, one.journal->loop(g),
					std::find(moving.begin(), moving.end(), g) != moving.end() ? "moved" : "stayed", committed ? "yes" : "NO",
					s ? (unsigned long long)s->term : 0ull, s ? (unsigned long long)s->committed : 0ull);
		ok = ok && committed && one.journal->loop(g) == k && s;
	}
	std::uint64_t received = 0;
	for (std::uint32_t k = 0; k != 3; ++k)
		received += one.host.transport->stats(k).received;
	std::printf("relayout: node 1 received %llu frames on 3 loops, %llu off their group's loop\n", (unsigned long long)received,
				(unsigned long long)one.misplaced.load());
	assert(ok && received && !one.misplaced);
}

// The per-frame rule and the group-open exchange over the wire, host 1 sending to host 2. Host
// 2 stores `ok` as host 1 does, four groups each with one open field differing, and `late` not
// yet. Each refusal shows in host 2's counters and in what reached its groups.
void identity() {
	constexpr std::uint32_t L = 2;
	Host one(1, L), two(2, L);
	one.open(addresses({&two}));
	two.open(addresses({&one}));
	const GroupId ok = 1001, cluster = 1002, group = 1003, epoch = 1004, profile = 1005, late = 1006;
	const auto differing = [](void (*change)(GroupOpen &)) {
		auto o = Host::test_open();
		change(o);
		return o;
	};
	one.stores({ok, cluster, group, epoch, profile, late});
	two.stores({ok});
	two.stores({cluster}, differing([](GroupOpen &o) { o.cluster[0] = 'X'; }));
	two.stores({group}, differing([](GroupOpen &o) { o.group[15] = 'X'; }));
	two.stores({epoch}, differing([](GroupOpen &o) { o.epoch[8] = 'X'; }));
	two.stores({profile}, differing([](GroupOpen &o) { o.profile[31] ^= 1; }));
	int zeros = 0;  // a zero cluster, group or epoch is refused at store
	for (auto zero : {+[](GroupOpen &o) { o.cluster = {}; }, +[](GroupOpen &o) { o.group = {}; }, +[](GroupOpen &o) { o.epoch = {}; }})
		try {
			two.stores({late}, differing(zero));
		} catch (const std::invalid_argument &) {
			++zeros;
		}
	std::printf("identity: store refused %d of 3 opens with a zero cluster, group or epoch\n", zeros);
	assert(zeros == 3);
	std::mutex mutex;
	std::map<std::pair<GroupId, std::string>, std::uint64_t> got;  // by group and payload
	for (std::uint32_t k = 0; k != L; ++k)
		two.transport->on_deliver(k, [&](const Received &r) {
			std::lock_guard hold(mutex);
			++got[{r.route.group, r.payload}];
			return true;
		});
	auto received = [&](GroupId g, const std::string &payload) {
		std::lock_guard hold(mutex);
		return got[{g, payload}];
	};
	auto from_group = [&](GroupId g) {
		std::lock_guard hold(mutex);
		std::uint64_t sum = 0;
		for (auto &[key, n] : got)
			sum += key.first == g ? n : 0;
		return sum;
	};
	auto send = [&](GroupId g, NodeId source, NodeId destination, std::string payload) {
		const auto k = one.transport->loop_of_group(g);
		one.post(k, [&one, g, source, destination, k, payload] {
			one.transport->send(k, LinkLane::Control, FrameKind::control, {g, source, destination}, 2, payload);
		});
	};
	auto counters = [&] {
		std::printf("identity: host 2 counts opens %llu, mismatched %llu, unstored %llu, unopened %llu, misrouted %llu, spoofed %llu; host 1 heard closed %llu\n",
					(unsigned long long)total(two, &HostTransportStats::opens), (unsigned long long)total(two, &HostTransportStats::mismatched),
					(unsigned long long)total(two, &HostTransportStats::unstored), (unsigned long long)total(two, &HostTransportStats::unopened),
					(unsigned long long)total(two, &HostTransportStats::misrouted), (unsigned long long)total(two, &HostTransportStats::spoofed),
					(unsigned long long)total(one, &HostTransportStats::closed));
	};
	one.start();
	two.start();
	step("identity: the connection comes up");
	warm([&] { send(ok, 1, 2, "warm"); }, [&] { return received(ok, "warm") > 0; });
	step("identity: 20 rounds of each refusal");
	for (int i = 0; i != 20; ++i) {
		for (auto g : {cluster, group, epoch, profile, late})
			send(g, 1, 2, "x");
		send(ok, 1, 7, "misrouted");  // a destination incarnation host 2 does not hold
		send(ok, 3, 2, "spoofed");    // incarnation 3, which the membership puts on node 3
		send(ok, 9, 2, "unnamed");    // an incarnation the membership does not name: admitted
		std::this_thread::sleep_for(20ms);
	}
	const bool settled = until(
		[&] {
			return total(two, &HostTransportStats::misrouted) == 20 && total(two, &HostTransportStats::spoofed) == 20 &&
				   total(two, &HostTransportStats::unopened) == 80 && received(ok, "unnamed") == 20;
		},
		20'000);
	counters();
	std::printf("identity: delivered of 20 each: cluster %llu, group %llu, epoch %llu, profile %llu, late %llu, misrouted %llu, spoofed %llu, unnamed %llu\n",
				(unsigned long long)from_group(cluster), (unsigned long long)from_group(group), (unsigned long long)from_group(epoch),
				(unsigned long long)from_group(profile), (unsigned long long)from_group(late), (unsigned long long)received(ok, "misrouted"),
				(unsigned long long)received(ok, "spoofed"), (unsigned long long)received(ok, "unnamed"));
	assert(settled);
	for (auto g : {cluster, group, epoch, profile, late})
		assert(from_group(g) == 0);
	assert(!received(ok, "misrouted") && !received(ok, "spoofed"));
	assert(total(two, &HostTransportStats::mismatched) >= 4 && total(two, &HostTransportStats::unstored) >= 20);

	step("identity: host 2 stores the late group; host 1 opens it again");
	two.loops[two.transport->loop_of_group(late)]->at([&] { two.store(late, 2, Host::test_open()); });
	const bool late_opened = until([&] { return send(late, 1, 2, "late"), received(late, "late") > 0; }, 20'000);
	std::printf("identity: once host 2 stored it, the late group's frames arrive: %s\n", late_opened ? "yes" : "NO");
	assert(late_opened);

	step("identity: host 1 stores ok again under another epoch");
	const auto epoch2 = differing([](GroupOpen &o) { o.epoch.fill('Y'); });
	one.loops[one.transport->loop_of_group(ok)]->at([&] { one.store(ok, 1, epoch2); });
	const auto mismatched = total(two, &HostTransportStats::mismatched);
	for (int i = 0; i != 20; ++i) {
		send(ok, 1, 2, "epoch2");
		std::this_thread::sleep_for(20ms);
	}
	const bool reopened = until([&] { return total(two, &HostTransportStats::mismatched) > mismatched; }, 20'000);
	std::this_thread::sleep_for(300ms);
	std::printf("identity: under host 1's new epoch, host 2 refused its open: %s, and delivered %llu of 20\n", reopened ? "yes" : "NO",
				(unsigned long long)received(ok, "epoch2"));
	assert(reopened && !received(ok, "epoch2"));
	step("identity: host 2 stores ok under the same epoch");
	two.loops[two.transport->loop_of_group(ok)]->at([&] { two.store(ok, 2, epoch2); });
	const bool agreed = until([&] { return send(ok, 1, 2, "agreed"), received(ok, "agreed") > 0; }, 20'000);
	std::printf("identity: once both store the new epoch, frames arrive: %s\n", agreed ? "yes" : "NO");
	assert(agreed);
	step("identity: host 2 stores ok again under a third epoch");
	two.loops[two.transport->loop_of_group(ok)]->at([&] { two.store(ok, 2, differing([](GroupOpen &o) { o.epoch.fill('Z'); })); });
	const auto restored = total(two, &HostTransportStats::mismatched);
	for (int i = 0; i != 20; ++i) {
		send(ok, 1, 2, "epoch3");
		std::this_thread::sleep_for(20ms);
	}
	const bool closed_again = until([&] { return total(two, &HostTransportStats::mismatched) > restored; }, 20'000);
	std::this_thread::sleep_for(300ms);
	std::printf("identity: once host 2 stored another epoch, host 1's open no longer holds: refused %s, delivered %llu of 20\n",
				closed_again ? "yes" : "NO", (unsigned long long)received(ok, "epoch3"));
	assert(closed_again && !received(ok, "epoch3"));

	step("identity: host 2 forgets ok");
	two.loops[two.transport->loop_of_group(ok)]->at([&] { two.transport->forget(ok); });
	const auto unstored = total(two, &HostTransportStats::unstored);
	for (int i = 0; i != 20; ++i) {
		send(ok, 1, 2, "forgotten");
		std::this_thread::sleep_for(20ms);
	}
	const bool refused = until([&] { return total(two, &HostTransportStats::unstored) >= unstored + 20; }, 20'000);
	counters();
	std::printf("identity: after host 2 forgot it, the group's frames are refused: %s, delivered %llu of 20\n", refused ? "yes" : "NO",
				(unsigned long long)received(ok, "forgotten"));
	assert(refused && !received(ok, "forgotten"));
	one.stop();
	two.stop();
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

// leftover: frames a read handed over before it failed (an oversized length) leave under their
// own connection, never under the next read's: node 1 never opens g, so g's frame is unopened.
void leftover() {
	Host two(2, 1), three(3, 1);
	two.open(addresses({&three}));
	three.open(addresses({&two}));
	const GroupId g = 1001;
	two.stores({g});
	three.stores({g});
	std::mutex mutex;
	std::map<NodeId, std::uint64_t> by_source;
	std::vector<std::string> seen;
	two.transport->on_deliver(0, [&](const Received &r) {
		std::lock_guard hold(mutex);
		++by_source[r.route.source];
		if (r.route.source == 1)
			seen.push_back("source 1 over node " + std::to_string(r.node) + ": " + r.payload);
		return true;
	});
	auto delivered = [&](NodeId source) {
		std::lock_guard hold(mutex);
		return by_source[source];
	};
	two.start();
	three.start();
	auto honest = [&] {
		three.post(0, [&three, g] { three.transport->send(0, LinkLane::Control, FrameKind::control, {g, 3, 2}, 2, "honest"); });
	};
	step("leftover: host 3 opens g on host 2");
	warm(honest, [&] { return delivered(3) > 0; });

	step("leftover: node 1 connects over raw Links and never opens g");
	LinkOptions options;
	options.connection.maximum_frame = 8 << 20;
	auto attacker = std::make_unique<RawPeer>(1, 2, two.port(), options);
	const bool up = attacker->dial(2);
	std::printf("leftover: node 1's connection to host 2 is up: %s\n", up ? "yes" : "NO");
	assert(up);

	step("leftover: node 1 sends a frame for g, then one over host 2's bound");
	attacker->send(RawPeer::frame(g, 1, 2, "evil"));
	attacker->send(RawPeer::frame(g, 1, 2, std::string(5 << 20, 'B')));
	const bool failed = until([&] { return attacker->ended > 0; }, 10'000);
	std::printf("leftover: host 2 ended node 1's connection: %s\n", failed ? "yes" : "NO");

	step("leftover: host 3 sends 20 frames");
	for (int i = 0; i != 20; ++i) {
		honest();
		std::this_thread::sleep_for(20ms);
	}
	std::this_thread::sleep_for(500ms);
	std::uint64_t unopened = 0, received = 0;
	for (std::uint32_t k = 0; k != two.loops.size(); ++k)
		unopened += two.transport->stats(k).unopened, received += two.transport->stats(k).received;
	{
		std::lock_guard hold(mutex);
		for (auto &s : seen)
			std::printf("leftover: host 2 delivered %s\n", s.c_str());
	}
	const auto bad = delivered(1);
	std::printf("leftover: host 2 received %llu frames, refused %llu unopened; delivered from incarnation 1 (never opened g): %llu; from 3: %llu\n",
				(unsigned long long)received, (unsigned long long)unopened, (unsigned long long)bad, (unsigned long long)delivered(3));
	std::printf("leftover: %s\n", bad ? "node 1's frame was admitted under host 3's open" : "no frame of node 1 admitted");
	attacker.reset();
	assert(failed && !bad && unopened >= 1 && delivered(3) > 0);
}

// reconnect: a peer's open holds on the connection it came on only. Node 1, over raw Links,
// opens g and its frame arrives; on its next connection, g's frame without the open is refused
// as unopened and closed back, and arrives once node 1 opens g there again.
void reconnect() {
	Host two(2, 1);
	two.open({});
	const GroupId g = 1001;
	two.stores({g});
	std::atomic<std::uint64_t> delivered{0};
	two.transport->on_deliver(0, [&](const Received &r) {
		delivered += r.route.source == 1;
		return true;
	});
	two.start();
	const auto open = encode_open(g, Host::test_open());
	const auto &stats = two.transport->stats(0);
	RawPeer one(1, 2, two.port());

	step("reconnect: node 1 opens g and sends a frame");
	const bool up = one.dial(2);
	assert(up);
	one.send(open);
	one.send(RawPeer::frame(g, 1, 2, "first"));
	const bool first = until([&] { return delivered == 1; }, 10'000);
	std::printf("reconnect: on the first connection, g's frame arrives: %s\n", first ? "yes" : "NO");

	step("reconnect: node 1 ends the connection and dials again");
	const bool retired = one.retire(2), again = one.dial(2);
	std::printf("reconnect: the first connection ended: %s; the second is up: %s\n", retired ? "yes" : "NO", again ? "yes" : "NO");
	assert(first && retired && again);

	step("reconnect: node 1 sends g's frame without its open");
	one.send(RawPeer::frame(g, 1, 2, "second"));
	const bool refused = until([&] { return stats.unopened >= 1 && one.closed >= 1; }, 5'000);
	std::this_thread::sleep_for(200ms);
	std::printf("reconnect: refused unopened %llu, closed back %llu, delivered %llu of 2\n", (unsigned long long)stats.unopened.load(),
				(unsigned long long)one.closed.load(), (unsigned long long)delivered.load());
	assert(refused && delivered == 1);

	step("reconnect: node 1 opens g on the second connection");
	one.send(open);
	one.send(RawPeer::frame(g, 1, 2, "third"));
	const bool reopened = until([&] { return delivered == 2; }, 10'000);
	std::printf("reconnect: once opened again, g's frame arrives: %s; opens %llu, mismatched %llu\n", reopened ? "yes" : "NO",
				(unsigned long long)stats.opens.load(), (unsigned long long)stats.mismatched.load());
	assert(reopened && stats.opens == 2 && stats.mismatched == 0 && stats.unopened == 1);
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

// The longest each loop of each node went without turning while it runs: a 10 ms probe posted to
// every loop, its wait counted until it runs. One loop late while the rest turn is a call that
// blocked that loop; every loop late at once is the host stopping the process. The first loop
// 1.5 s late prints every thread's stack, between two readings of each loop's run state and CPU
// time: a late loop that ran its CPU runs a long handler, one runnable without CPU is a thread the
// host does not run, one in U waits in the kernel.
// The probe LoopLags reads as in U, or -1: FETCH_ALONGSIDE_STALL's stand-in for a kernel wait.
std::atomic<long> forced_u{-1};
struct LoopLags {
	struct Probe {
		std::atomic<std::int64_t> posted{-1};  // ms since `began`, -1 when none waits
		std::atomic<std::uint64_t> worst{0};
		std::atomic<std::uint64_t> kernel{0};  // the longest run of U samples while it waits
	};
	std::vector<Node *> nodes;
	std::uint32_t L;
	std::shared_ptr<std::vector<Probe>> probes;
	std::atomic<bool> done{false};
	bool dumped = false;  // the sampler's own
	Spindump spindump{"loop-lags"};  // a stuck loop in state U: its kernel stacks
	KernelProbe kernel;  // the kernel's network memory and pages since the probe began
	std::vector<std::int64_t> noted;  // per loop, the probe its U-state line was printed for
	std::vector<std::int64_t> in_u;   // per loop, when its current run of U samples began, or -1
	std::thread thread;
	// A loop 250 ms without turning, once it is in U: its thread, user stack, kernel entry and the
	// kernel's counters, and the spindump starts (its kernel stacks while the wait lasts).
	void note(std::size_t i, std::int64_t waited) {
		auto &loop = *nodes[i / L]->host.loops[i % L];
		char state = '?';
		(void)thread_cpu_us(loop.thread, state);
		if (state != 'U')
			return;
		noted[i] = (*probes)[i].posted.load();
		std::uint64_t tid = 0;
#ifdef __APPLE__
		(void)pthread_threadid_np(loop.thread.native_handle(), &tid);
#endif
		const auto stack = loop_stack(loop), entry = kernel_entry(loop);
		spindump.start();
		std::printf("loop-lags: node %llu loop %zu %lld ms without turning, in U (thread 0x%llx):%s;%s%s\n",
					(unsigned long long)nodes[i / L]->host.node, i % L, (long long)waited, (unsigned long long)tid, stack.c_str(),
					entry.c_str(), kernel.sample().c_str());
		std::fflush(stdout);
	}
	LoopLags(std::vector<Node *> of, std::uint32_t loops)
		: nodes(std::move(of)), L(loops), probes(std::make_shared<std::vector<Probe>>(nodes.size() * L)), noted(probes->size(), -1),
		  in_u(probes->size(), -1) {
		thread = std::thread([this] {
			while (!done) {
				for (std::size_t i = 0; i != probes->size(); ++i) {
					auto &p = (*probes)[i];
					const auto now = std::int64_t(ms_since(began));
					if (const auto at = p.posted.load(); at >= 0) {
						p.worst = std::max<std::uint64_t>(p.worst, std::uint64_t(now - at));
						const char run = now - at >= 20 ? state(i) : '?';
						if (run == 'U') {
							if (in_u[i] < 0)
								in_u[i] = now;
							p.kernel = std::max<std::uint64_t>(p.kernel, std::uint64_t(now - in_u[i]));
						} else
							in_u[i] = -1;
						if (now - at >= 250 && noted[i] != at)
							note(i, now - at);
						// A loop in U has its user stack in its U line and its kernel stacks in the
						// spindump; the dump would freeze the process and this count with it.
						if (now - at >= 1'500 && run != 'U' && !std::exchange(dumped, true)) {
							std::printf("node %llu loop %zu has not turned for %lld ms; every thread's stack:\n",
										(unsigned long long)nodes[i / L]->host.node, i % L, (long long)(now - at));
							const auto before = threads();
							if (before[i].second == 'U')
								spindump.start();
							const auto t = steady::now();
							print_stacks();
							const auto after = threads();
							const auto ms = ms_since(t);
							for (std::size_t j = 0; j != probes->size(); ++j)
								std::printf("node %llu loop %zu: %c then %c, %llu ms of CPU in %llu ms\n", (unsigned long long)nodes[j / L]->host.node,
											j % L, before[j].second, after[j].second,
											(unsigned long long)((after[j].first - std::min(after[j].first, before[j].first)) / 1000), (unsigned long long)ms);
						}
						continue;
					}
					in_u[i] = -1;
					p.posted = now;
					nodes[i / L]->host.post(std::uint32_t(i % L), [probes = probes, i] {
						auto &q = (*probes)[i];
						q.worst = std::max<std::uint64_t>(q.worst, ms_since(began) - std::uint64_t(q.posted.load()));
						q.posted = -1;
					});
				}
				std::this_thread::sleep_for(10ms);
			}
		});
	}
	// Each loop's thread: its CPU microseconds and run state.
	std::vector<std::pair<std::uint64_t, char>> threads() const {
		std::vector<std::pair<std::uint64_t, char>> r(probes->size(), {0, '?'});
		for (std::size_t j = 0; j != r.size(); ++j)
			r[j].first = thread_cpu_us(nodes[j / L]->host.loops[j % L]->thread, r[j].second);
		return r;
	}
	std::uint64_t worst(std::size_t node, std::uint32_t loop) const { return (*probes)[node * L + loop].worst; }
	// The longest a node's loop sat in an uninterruptible kernel wait (U) without turning.
	std::uint64_t kernel_wait(std::size_t node, std::uint32_t loop) const { return (*probes)[node * L + loop].kernel; }
	char state(std::size_t i) const {
		if (forced_u.load() == long(i))
			return 'U';
		char r = '?';
		(void)thread_cpu_us(nodes[i / L]->host.loops[i % L]->thread, r);
		return r;
	}
	void stop() {
		if (!done.exchange(true)) {
			thread.join();
			spindump.print();
		}
	}
	~LoopLags() { stop(); }
};

// slow-sync (consensus-inline-sync-loop A1): three nodes of one loop each, so the group's journal
// and every link of a node share its one loop; a follower's next journal operation is held 6 s
// (a runner's slow sync). Its loop keeps turning, so no node loses a peer and the leader keeps its
// term, and commits go on through the leader and the other follower meanwhile.
void slow_sync() {
	const GroupId g = groups_on(1, 0, 1)[0];
	Cluster c("slow-sync", {g});
	for (NodeId n = 1; n <= 3; ++n)
		c.start(n, 1);
	auto all = c.of({1, 2, 3});
	step("slow-sync: the group elects and commits");
	assert(commit_everywhere(all, g, "before", 30'000));
	const NodeId leader = c.leader({1, 2, 3}, g);
	assert(leader);
	const Term term = c.nodes[leader]->state(g)->term;
	const NodeId slow = leader == 1 ? 2 : 1, other = 6 - leader - slow;
	auto gone = [&] {
		std::uint64_t sum = 0;
		for (auto *n : all)
			sum += n->host.transport->stats(0).gone;
		return sum;
	};
	const auto gone_before = gone();
	step("slow-sync: node " + std::to_string(slow) + "'s next journal operation takes 6 s; commits go on");
	Lag lag;
	LoopLags lags(all, 1);
	c.nodes[slow]->per[0]->io.delay = 6'000;
	const auto start = steady::now();
	unsigned commits = 0;
	bool quorum = true;  // each command on the leader and the other follower within 2 s
	std::uint64_t slowest = 0;
	while (ms_since(start) < 7'000) {
		const auto begun = steady::now();
		const auto command = "during " + std::to_string(++commits);
		const bool ok = commit_everywhere(c.of({NodeId(leader), NodeId(other)}), g, command, 2'000);
		quorum &= ok;
		slowest = std::max(slowest, ms_since(begun));
		std::this_thread::sleep_for(100ms);
	}
	step("slow-sync: every node catches up");
	const bool caught_up = commit_everywhere(all, g, "after", 30'000);
	lags.stop();
	const auto lagged = lag.stop();
	const auto held = c.nodes[slow]->per[0]->io.longest.load();
	auto s = c.nodes[leader]->state(g);
	const bool kept = s && s->role == Role::Leader && s->term == term;
	const auto lost = gone() - gone_before;
	std::uint64_t turned = 0;
	for (std::size_t n = 0; n != all.size(); ++n)
		turned = std::max(turned, lags.worst(n, 0));
	const auto bound = 1'000 + lagged;
	const bool ok = held >= 6'000 && lost == 0 && kept && quorum && caught_up && turned < bound;
	std::printf("slow-sync: node %llu's journal operation held %llu ms; its loop and every node's turned within %llu ms (%llu allowed: "
				"1,000 plus the host's %llu ms of lag); peers lost %llu; node %llu %s term %llu; %u commits on the leader and node %llu "
				"within 2 s each: %s (slowest %llu ms); all three caught up: %s; %s\n",
				(unsigned long long)slow, (unsigned long long)held, (unsigned long long)turned, (unsigned long long)bound,
				(unsigned long long)lagged, (unsigned long long)lost, (unsigned long long)leader, kept ? "keeps" : "LOST", (unsigned long long)term,
				commits, (unsigned long long)other, quorum ? "yes" : "NO", (unsigned long long)slowest, caught_up ? "yes" : "NO",
				ok ? "ok" : "FAILED");
	assert(ok);
}

// fetch-alongside-consensus (D102, Peers' F2 on the lane's fetch): three nodes of 4 loops, a
// group's Drivers over the transport; rounds of four 8 MiB fetches (method 1), both ways between
// nodes, through 1 MiB lane budgets, while a command commits every 50 ms. Every fetch arrives
// exact, every commit lands on all three within 2 s, and the leader keeps its term. The group
// shares its loop with links that serve fetches, as a host places them by default: on nodes 2
// and 3 it sits with the link to node 1, which serves node 1's fetches. Its journal syncs off the
// loop (the native completion), so a runner's slow sync holds the Driver, never the links. Each round's
// replies are built before its fetches go out and the readers move them out, so no connection's
// loop builds 8 MiB: a host serves from memory (docs/mechanisms/peer-fetch.md). The 2 s allows
// what the host took: the longest journal operation, process stall and uninterruptible kernel
// wait of a loop that carries the group (a runner short of network memory sleeps a non-blocking
// send in its mbuf allocator). The term allows a stall or such a wait past the 1,000 ms
// election timeout, or the leader's own journal operation past it: a Core whose persistence is
// out does not drive (ARCHITECTURE.md, Core), so that leader sends nothing until its sync
// completes. A follower's slow sync keeps the term.
// FETCH_ALONGSIDE_SLOW_SYNC=ms makes one follower's next sync that slow;
// FETCH_ALONGSIDE_SLOW_READ=ms makes building each of node 2's first two replies (round 1's)
// that slow. fetch-alongside-leader-sync makes the leader's next sync 6 s slow.
std::string pattern(std::size_t n, unsigned seed) {
	std::string s(n, '\0');
	for (std::size_t i = 0; i != n; ++i)
		s[i] = char((i * 2654435761u + seed * 40503u) >> 13);
	return s;
}
void fetch_alongside(std::uint64_t leader_sync = 0) {
	constexpr std::size_t size = 8 << 20, budget = 1 << 20;
	// The group on the loop of the Control links to node 1; the fetches run on the bulk loop.
	constexpr std::uint32_t L = 4;
	const std::uint32_t group_loop = j::host_detail::loop(j::host_detail::slot(1), L);
	const GroupId g = groups_on(L, group_loop, 1)[0];
	std::uint64_t slow_read = 0;
	std::atomic<int> slow_replies{0};
	if (const char *ms = std::getenv("FETCH_ALONGSIDE_SLOW_READ")) {
		slow_read = std::strtoull(ms, nullptr, 10);
		slow_replies = 2;
		std::printf("fetch-alongside: building each of node 2's first two replies takes %s ms longer\n", ms);
	}
	// Node n's reply.
	auto reply = [&](NodeId n) {
		auto bytes = pattern(size, unsigned(n));
		if (n == 2 && slow_read && slow_replies.fetch_sub(1) > 0)
			std::this_thread::sleep_for(std::chrono::milliseconds(slow_read));
		return bytes;
	};
	// Each node's replies built for the round; a fetch asked again past them builds its own on
	// the loop, counted.
	struct Replies {
		std::mutex mutex;
		std::vector<std::string> ready;
		std::atomic<std::uint64_t> on_loop{0};
	};
	std::array<Replies, 4> replies;
	Cluster c(leader_sync ? "fetch-alongside-leader-sync" : "fetch-alongside", {g});  // a journal directory each: ctest runs both at once
	c.options_of = [&reply, &replies](NodeId n) {
		HostTransportOptions o;
		o.rpc.outgoing_bytes = o.rpc.calling_bytes = budget;
		o.rpc.serving_bytes = 8 * size;  // the replies a node serves at once: `fetches` (4) for each of two peers
		o.rpc.fetch_bytes = 2 * size;
		o.rpc.reader = bytes_reader([n, &reply, &replies](std::string_view name) -> std::optional<std::string> {
			if (name != "history/table")
				return std::nullopt;
			auto &r = replies[n];
			{
				std::lock_guard hold(r.mutex);
				if (!r.ready.empty()) {
					auto bytes = std::move(r.ready.back());
					r.ready.pop_back();
					return bytes;
				}
			}
			++r.on_loop;
			return reply(n);
		});
		return o;
	};
	for (NodeId n = 1; n <= 3; ++n)
		c.start(n, L);
	for (NodeId n = 2; n <= 3; ++n)
		assert(c.nodes[n]->host.transport->loop_of_node(1) == c.nodes[n]->host.transport->loop_of_group(g) && "the group shares node 1's Control link's loop");
	auto all = c.of({1, 2, 3});
	step("fetch-alongside: the group elects and commits");
	assert(commit_everywhere(all, g, "before", 30'000));
	const NodeId leader = c.leader({1, 2, 3}, g);
	assert(leader);
	const Term term = c.nodes[leader]->state(g)->term;

	struct Fetched {
		std::atomic<bool> done{false};
		std::error_code error;
		std::optional<std::string> bytes;
		std::uint64_t ended = 0;  // ms into the rounds
	};
	steady::time_point start;
	auto fetch = [&](NodeId from, NodeId peer) {
		auto got = std::make_shared<Fetched>();
		auto &h = c.nodes[from]->host;
		h.loops[h.transport->bulk_loop_of_node(peer)]->at([&] {
			h.transport->fetch(peer, "history/table", [got, &start](std::error_code e, std::optional<std::string> b) {
				got->error = e;
				got->bytes = std::move(b);
				got->ended = ms_since(start);
				got->done = true;
			});
			return 0;
		});
		return got;
	};
	std::uint64_t quiet = 0;
	for (int i = 0; i != 4; ++i) {
		for (auto *n : all)
			for (auto &p : n->per)
				p->io.longest = 0;
		Stalls stalls;
		LoopLags lags(all, L);
		const auto begun = steady::now();
		const auto command = "quiet " + std::to_string(i);
		const bool ok = commit_everywhere(all, g, command, 2'000);
		const auto took = ms_since(begun);
		const auto stalled = stalls.stop();
		lags.stop();
		quiet = std::max(quiet, took);
		if (!ok) {
			std::printf("fetch-alongside: command %s not on all three within 2,000 ms (%llu ms); the host stalled this process at most %llu ms\n",
						command.c_str(), (unsigned long long)took, (unsigned long long)stalled);
			for (NodeId n = 1; n <= 3; ++n) {
				auto *node = c.nodes[n].get();
				std::string turned, longest;  // per loop, "a/b/c/d"
				for (std::uint32_t k = 0; k != L; ++k) {
					turned += (k ? "/" : "") + std::to_string(lags.worst(n - 1, k));
					longest += (k ? "/" : "") + std::to_string(node->per[k]->io.longest.load());
				}
				auto s = node->state(g);
				std::printf("fetch-alongside: node %llu has it: %s; %s in term %llu, committed %llu, applied %llu, last %llu; its loops "
							"went at most %s ms without turning, their longest journal operations took %s ms\n",
							(unsigned long long)n, node->has(g, command) ? "yes" : "NO",
							!s ? "no state" : s->role == Role::Leader ? "leader" : "not leader", (unsigned long long)(s ? s->term : 0),
							(unsigned long long)(s ? s->committed : 0), (unsigned long long)(s ? s->applied : 0),
							(unsigned long long)(s ? s->last : 0), turned.c_str(), longest.c_str());
			}
		}
		assert(ok);
		std::this_thread::sleep_for(50ms);
	}
	const std::vector<std::pair<NodeId, NodeId>> pairs{{1, 2}, {1, 3}, {3, 2}, {2, 3}};
	constexpr unsigned rounds = 4;
	unsigned round = 0, exact = 0, commits = 0;
	std::uint64_t slowest = 0;
	bool committed = true;
	std::vector<std::shared_ptr<Fetched>> fetches;
	std::vector<std::string> misses;  // each inexact fetch, each commit past 2 s, the first term change
	// Each inexact fetch: its error, or its first byte that differs from the pattern.
	auto check = [&](const Fetched &f, std::pair<NodeId, NodeId> pair) {
		const auto want = pattern(size, unsigned(pair.second));
		if (!f.error && f.bytes && *f.bytes == want)
			return true;
		std::string what = f.error ? "error " + f.error.message() : !f.bytes ? std::string("nullopt") : "";
		if (what.empty()) {
			const auto &got = *f.bytes;
			std::size_t at = 0;
			while (at != std::min(got.size(), want.size()) && got[at] == want[at])
				++at;
			char text[160];
			std::snprintf(text, sizeof text, "%zu bytes of %zu, first differing byte %zu (got %d, want %d)", got.size(), want.size(), at,
						  at < got.size() ? int(static_cast<unsigned char>(got[at])) : -1, int(static_cast<unsigned char>(want[at])));
			what = text;
		}
		misses.push_back("round " + std::to_string(round) + ": node " + std::to_string(pair.first) + "'s fetch from node " +
						 std::to_string(pair.second) + " ended at " + std::to_string(f.ended) + " ms: " + what);
		return false;
	};
	for (auto *n : all)
		for (auto &p : n->per)
			p->io.longest = 0;
	// FETCH_ALONGSIDE_SLOW_SYNC=ms: a follower's next journal operation takes that much longer.
	if (const char *ms = std::getenv("FETCH_ALONGSIDE_SLOW_SYNC")) {
		const NodeId slow = leader == 2 ? 3 : 2;
		c.nodes[slow]->per[c.nodes[slow]->host.transport->loop_of_group(g)]->io.delay = std::strtoull(ms, nullptr, 10);
		std::printf("fetch-alongside: node %llu's next journal operation takes %s ms longer\n", (unsigned long long)slow, ms);
	}
	if (leader_sync) {
		c.nodes[leader]->per[group_loop]->io.delay = leader_sync;
		std::printf("fetch-alongside: node %llu's (the leader's) next sync takes %llu ms longer\n", (unsigned long long)leader,
					(unsigned long long)leader_sync);
	}
	// The loops that carry the group: each node's group loop and the links between the leader
	// and its followers. Only their kernel waits are the host's for the commit bound and the term.
	auto carries = [&](NodeId n, std::uint32_t k) {
		auto &t = *c.nodes[n]->host.transport;
		if (k == group_loop)
			return true;
		if (n != leader)
			return k == t.loop_of_node(leader);
		return k == t.loop_of_node(leader == 1 ? 2 : 1) || k == t.loop_of_node(leader == 3 ? 2 : 3);
	};
	// FETCH_ALONGSIDE_STALL=kind:ms blocks loops at round 2 for ms, LoopLags reading one as in a
	// kernel wait (U): kernel, the leader's group loop in U; follower-kernel, a follower's; user,
	// the leader's group loop in user space while a loop that carries no group is in U.
	std::string stall_kind;
	std::uint64_t stall_ms = 0;
	if (const char *v = std::getenv("FETCH_ALONGSIDE_STALL"); v && std::strchr(v, ':')) {
		stall_kind.assign(v, std::strchr(v, ':'));
		stall_ms = std::strtoull(std::strchr(v, ':') + 1, nullptr, 10);
	}
	auto stall = [&] {
		const NodeId at = stall_kind == "follower-kernel" ? (leader == 2 ? 3 : 2) : leader;
		std::uint32_t k = group_loop;
		if (stall_kind == "user") {
			c.nodes[at]->host.post(group_loop, [stall_ms] { std::this_thread::sleep_for(std::chrono::milliseconds(stall_ms)); });
			k = 0;
			while (k != L && carries(at, k))
				++k;
			assert(k != L && "a loop without the group");
		} else
			assert((stall_kind == "kernel" || stall_kind == "follower-kernel") && "FETCH_ALONGSIDE_STALL=kernel|follower-kernel|user:ms");
		const long probe = long((at - 1) * L + k);
		c.nodes[at]->host.post(k, [probe, stall_ms] {
			forced_u = probe;
			std::this_thread::sleep_for(std::chrono::milliseconds(stall_ms));
			forced_u = -1;
		});
		std::printf("fetch-alongside: node %llu's loop %u reads as in a kernel wait for %llu ms (%s)\n", (unsigned long long)at, k,
					(unsigned long long)stall_ms, stall_kind.c_str());
	};
	Stalls stalls;
	LoopLags lags(all, L);
	bool changed = false;
	step("fetch-alongside: " + std::to_string(rounds) + " rounds of four 8 MiB fetches beside commits");
	start = steady::now();
	while (ms_since(start) < 60'000) {
		if (std::all_of(fetches.begin(), fetches.end(), [](auto &f) { return f->done.load(); })) {
			for (std::size_t i = 0; i != fetches.size(); ++i)
				exact += check(*fetches[i], pairs[i]);
			fetches.clear();
			if (round == rounds)
				break;
			++round;
			if (stall_ms && round == 2)
				stall();
			for (auto [from, peer] : pairs) {
				auto bytes = reply(peer);
				std::lock_guard hold(replies[peer].mutex);
				replies[peer].ready.push_back(std::move(bytes));
			}
			for (auto [from, peer] : pairs)
				fetches.push_back(fetch(from, peer));
		}
		const auto begun = ms_since(start);
		const bool ok = commit_everywhere(all, g, "command " + std::to_string(++commits), 30'000);
		const auto took = ms_since(start) - begun;
		committed &= ok;
		slowest = std::max(slowest, took);
		if (!ok || took > 2'000)
			misses.push_back("command " + std::to_string(commits) + " began at " + std::to_string(begun) + " ms: " +
							 (ok ? "on all three in " + std::to_string(took) + " ms" : "not on all three within 30 s"));
		if (auto s = c.nodes[leader]->state(g); !changed && !(s && s->role == Role::Leader && s->term == term)) {
			changed = true;
			misses.push_back("node " + std::to_string(leader) + " no longer leads term " + std::to_string(term) + " at " +
							 std::to_string(ms_since(start)) + " ms");
		}
		std::this_thread::sleep_for(50ms);
	}
	const auto elapsed = ms_since(start);
	const auto stalled = stalls.stop();
	lags.stop();
	std::uint64_t kernel = 0;  // the longest kernel wait of a loop that carries the group
	for (NodeId n = 1; n <= 3; ++n)
		for (std::uint32_t k = 0; k != L; ++k)
			if (carries(n, k))
				kernel = std::max(kernel, lags.kernel_wait(n - 1, k));
	auto s = c.nodes[leader]->state(g);
	const bool kept = s && s->role == Role::Leader && s->term == term;
	std::uint64_t held = 0;
	for (auto *n : all)
		for (auto &p : n->per)
			held = std::max<std::uint64_t>(held, p->io.longest);
	const auto host = held + stalled + kernel, bound = 2'000 + host;
	const auto led = c.nodes[leader]->per[group_loop]->io.longest.load();  // the leader's own longest journal operation
	const bool timely = committed && slowest < bound, leads = kept || stalled >= 1'000 || kernel >= 1'000 || led >= 1'000;
	for (auto &m : misses)
		std::printf("fetch-alongside: %s\n", m.c_str());
	std::printf("fetch-alongside: links to nodes 1, 2 and 3 on loops %u, %u and %u of %u; the group on loop %u\n",
				j::host_detail::loop(j::host_detail::slot(1), L), j::host_detail::loop(j::host_detail::slot(2), L),
				j::host_detail::loop(j::host_detail::slot(3), L), L, group_loop);
	for (NodeId n = 1; n <= 3; ++n) {
		auto &h = c.nodes[n]->host;
		std::uint64_t gone = 0, links = 0, aborted = 0, timed_out = 0;
		std::string turned, took;  // per group loop, "a/b/c/d"
		for (std::uint32_t k = 0; k != h.loops.size(); ++k) {
			if (k < L) {
				turned += (k ? "/" : "") + std::to_string(lags.worst(n - 1, k));
				took += (k ? "/" : "") + std::to_string(c.nodes[n]->per[k]->io.longest.load());
			}
			gone += h.transport->stats(k).gone;
			links += h.loops[k]->at([&] { return h.transport->link_stats(k).established; });
			aborted += h.transport->lane_stats(k).ended(rpc::Outcome::connection_aborted);
			timed_out += h.transport->lane_stats(k).ended(rpc::Outcome::timed_out);
		}
		auto t = c.nodes[n]->state(g);
		std::printf("fetch-alongside: node %llu: %llu links established, %llu peers gone, calls ended connection_aborted %llu, "
					"timed_out %llu; %s in term %llu; its loops went at most %s ms without turning, their longest journal "
					"operations took %s ms\n",
					(unsigned long long)n, (unsigned long long)links, (unsigned long long)gone, (unsigned long long)aborted,
					(unsigned long long)timed_out, !t ? "no state" : t->role == Role::Leader ? "leader" : "not leader",
					(unsigned long long)(t ? t->term : 0), turned.c_str(), took.c_str());
	}
	std::printf("fetch-alongside: the host stalled this process at most %llu ms (a stack dump, not counted: %llu ms); replies built on a loop (asked again): %llu\n",
				(unsigned long long)stalled, (unsigned long long)dump_stall.load(), (unsigned long long)(replies[1].on_loop + replies[2].on_loop + replies[3].on_loop));
	std::printf("fetch-alongside: %u rounds of %zu x 8 MiB fetched through 1 MiB lane budgets in %llu ms, %u of %u exact; %u commits "
				"beside them, each on all three within %llu ms (2,000 plus the host's %llu: a journal operation's %llu, a stall's %llu, a "
				"loop's kernel wait %llu): %s "
				"(slowest %llu ms; 4 quiet ones before, slowest %llu ms); node %llu leads in term %llu throughout "
				"(its own longest journal operation %llu ms): %s\n",
				round, pairs.size(), (unsigned long long)elapsed, exact, rounds * unsigned(pairs.size()), commits, (unsigned long long)bound,
				(unsigned long long)host, (unsigned long long)held, (unsigned long long)stalled, (unsigned long long)kernel, timely ? "yes" : "NO",
				(unsigned long long)slowest,
				(unsigned long long)quiet, (unsigned long long)leader, (unsigned long long)term, (unsigned long long)led,
				kept ? "yes" : leads ? "no, allowed: the host or its own journal operation held it past the election timeout" : "NO");
	assert(round == rounds && exact == rounds * pairs.size() && timely && leads);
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
} // namespace

int main(int argc, char **argv) {
	if (argc != 3) {
		std::fprintf(stderr, "usage: %s <fixture dir> threads|credit|reader|upload|driver|slow-sync|refill|identity|joiner|lagging|leftover|reconnect|backlog|owe-order|receive-bound|relayout|scan|order|fetch-alongside-consensus|fetch-alongside-leader-sync|install|rotate-sender|rotate-receiver|rotate-held|budgets|post-bound\n", argv[0]);
		return 2;
	}
#ifndef SO_NOSIGPIPE
	std::signal(SIGPIPE, SIG_IGN);
#endif
#ifdef __linux__
	::prctl(PR_SET_PTRACER, PR_SET_PTRACER_ANY);  // the watchdog's gdb attaches to its parent
#endif
	std::setvbuf(stdout, nullptr, _IOLBF, 0);  // what ran reaches the log of a run that is killed
	fixture = argv[1];
	const std::string which = argv[2];
	// Under ctest's 120 s, and 240 s for the cases that elect and change membership more than once.
	const bool long_case = which == "joiner" || which == "lagging" || which == "relayout" || which == "install" || which.starts_with("rotate-");
	Watchdog watchdog(long_case ? 220s : 100s);
	if (which == "threads")
		threads();
	else if (which == "credit")
		timed("credit", credit);
	else if (which == "reader")
		timed("reader", reader);
	else if (which == "upload")
		timed("upload", upload);
	else if (which == "driver")
		driver(), quiescent(), quiescent_fence(), slow_sync();
	else if (which == "slow-sync")
		slow_sync();
	else if (which == "refill")
		refill();
	else if (which == "identity")
		identity();
	else if (which == "leftover")
		leftover();
	else if (which == "reconnect")
		reconnect();
	else if (which == "backlog")
		backlog();
	else if (which == "owe-order")
		owe_order();
	else if (which == "receive-bound")
		receive_bound();
	else if (which == "fetch-alongside-consensus")
		fetch_alongside();
	else if (which == "fetch-alongside-leader-sync")
		fetch_alongside(6'000);
	else if (which == "joiner")
		joiner();
	else if (which == "lagging")
		lagging();
	else if (which == "relayout")
		relayout();
	else if (which == "scan")
		scan();
	else if (which == "order")
		order();
	else if (which == "install")
		install();
	else if (which == "rotate-sender")
		rotate_install("rotate-sender", false, false);
	else if (which == "rotate-receiver")
		rotate_install("rotate-receiver", true, false);
	else if (which == "rotate-held")
		rotate_install("rotate-held", true, true);
	else if (which == "budgets")
		budgets();
	else if (which == "post-bound")
		post_bound();
	else
		return 2;
	std::printf("%s: ok\n", which.c_str());
	return 0;
}

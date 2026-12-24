// A Control link closed gracefully is no node gone (docs/mechanisms/host-transport.md, Node
// gone): two hosts over loopback with the TLS fixture, every loop on its own thread.
//   rotate   A1: one group of voters {1, 2}, quiescent, led on host 2; host 2's rotating reload
//            closes Control gracefully: neither host reports the other gone, and 3 s later host
//            1's follower keeps its term and leader (control: graceful-gone)
//   stopped  A2: the hosts refuse every hello, host 2 closes Control gracefully, then stops: host
//            1 reports it gone once, at dead_after past the close, within one redial spacing and
//            the lag (controls: graceful-gone, graceful-never-gone)
//   back     A2: the hosts refuse every hello for half of dead_after past host 2's graceful close,
//            then take them again: no host reports the other gone (control: graceful-gone)
//   hang     A2: host 2 closes Control gracefully and stops, and a listener that never accepts takes
//            its port: host 1's redial hangs in the TLS handshake, and host 1 still reports host 2
//            gone once, at dead_after past the close (control: dialing-stops-confirm)
//   consensus_transport_graceful_test <fixture dir> rotate|stopped|back|hang
#include "consensus/driver.h"
#include "rpc_hosts.h"
#include <arpa/inet.h>
#include <completion/posix.h>
#include <csignal>
#include <cstring>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <unistd.h>

namespace {
namespace j = kronuz::journal;

bool ok = true;
void check(const char *c, bool value, const char *what) {
	if (!value) {
		ok = false;
		std::printf("FAIL: %s: %s\n", c, what);
	}
}

// A node's hello check that refuses every hello while `refusing` holds.
task::task<std::uint32_t> refuse_while(const std::atomic<bool> *refusing) { co_return refusing->load() ? 7u : 0u; }

// The options both hosts run with: dead_after short enough to wait out in a test.
HostTransportOptions short_dead_after(const std::atomic<bool> *refusing = nullptr) {
	HostTransportOptions o;
	o.links.connection.keepalive = 250ms;
	o.links.connection.dead_after = 1500ms;
	if (refusing)
		o.links.check_boot = [refusing](const NodeHello &, task::scheduler_ref) { return refuse_while(refusing); };
	return o;
}

// Node-gone reports on a host's group loop, and when the first came.
struct Gone {
	std::atomic<std::uint64_t> count{0};
	std::atomic<std::int64_t> first_ms{-1};  // since `since`
	steady::time_point since = steady::now();
	void report() {
		if (count++ == 0)
			first_ms = std::int64_t(ms_since(since));
	}
};

struct Member;
struct Sink {
	Member *member = nullptr;
	void operator()(GroupId g, Send n);
	void operator()(GroupId g, Committed n);
	template <class N> void operator()(GroupId, N &&) {}
};
const j::TurnLogOptions turn_options{16 * 1024, 1024, 1, 4, 4096};
const j::AdmissionLimits admission{{256u << 20, 8192}, {256 * 1024, 3}, {64u << 20, 4}, 32, 3};

// A host of one group loop and one bulk loop, its Driver on the group loop over a journal in
// `directory`, the transport's node-gone reports wired to leader_gone.
struct Member {
	Host host;
	std::filesystem::path directory;
	std::unique_ptr<j::Host> journal;
	j::InlineCompletion io;
	Sink sink{this};
	std::unique_ptr<Driver<Sink>> driver;
	task::cancel_source stop;
	std::atomic<bool> turns_done{false}, driver_done{false};
	Gone gone;
	Member(NodeId id, const std::string &name) : host(id, 1), directory(std::filesystem::current_path() / (name + std::to_string(id))) {
		std::filesystem::remove_all(directory);
		std::filesystem::create_directories(directory);
		::chmod(directory.c_str(), 0700);
	}
	void open(const std::map<NodeId, PeerAddress> &peers, GroupId g) {
		host.open(peers, short_dead_after());
		journal = std::make_unique<j::Host>(std::make_shared<j::PosixIO>(directory, j::PosixIOOptions{j::FlushMode::plain}),
											j::Identity{'N', char('0' + host.node)}, j::HostOptions{1, turn_options});
		auto ref = task::scheduler_ref::of(host.loops[0]->scheduler);
		driver = std::make_unique<Driver<Sink>>(Seams{ref, j::completion_ref::of(io), *journal, 0, host.node * 31}, sink);
		task::spawn(ref, journal->driver(0).run(j::completion_ref::of(io), stop.token()), [this](std::exception_ptr) { turns_done = true; });
		task::spawn(ref, driver->run(stop.token()), [this](std::exception_ptr) { driver_done = true; });
		host.transport->on_node_gone(0, [this](NodeId node) {
			gone.report();
			driver->leader_gone(node);
		});
		host.transport->on_deliver(0, [this](const Received &r) {
			auto message = receive_message(r);
			if (!message)
				return false;
			driver->receive(r.route.group, std::move(*message));
			return true;
		});
		host.start();
		std::promise<void> opened;
		auto done = opened.get_future();
		host.post(0, [&, g, ref] {
			GroupOptions o;
			o.configuration.local = host.node;
			o.configuration.voters = {1, 2};
			o.configuration.cluster[0] = 'T';
			o.configuration.configuration[0] = 'G';
			o.admission = admission;
			o.scheduling = WorkerLimits{16, 128};
			o.limits.command_bytes = o.limits.rpc_bytes = 4096;
			o.timing.quiesce = true;
			driver->open(g, std::move(o));
			task::spawn(ref, driver->create(g, j::Identity{'G', char('0' + host.node)}), [this, g, &opened](std::exception_ptr e) {
				assert(!e && "create");
				host.transport->store(g, host.node);
				opened.set_value();
			});
		});
		done.wait();
	}
	std::optional<Driver<Sink>::GroupState> state(GroupId g) {
		return host.loops[0]->at([&] { return driver->state(g); });
	}
	// The transport stops, then the Driver, destroyed on its loop, then the journal and the loops.
	~Member() {
		if (driver && host.running) {
			host.transport->stop();
			for (std::uint32_t k = 0; k != host.loops.size(); ++k)
				for (int i = 0; !host.loops[k]->at([&] { return host.transport->drained(k); }); ++i) {
					assert(i < 2000 && "transport drains");
					std::this_thread::sleep_for(5ms);
				}
			host.loops[0]->at([&] { stop.request(task::cancel_reason::shutdown); });
			for (int i = 0; !(turns_done && driver_done); ++i) {
				assert(i < 2000 && "the Driver stops");
				std::this_thread::sleep_for(5ms);
			}
			host.loops[0]->at([&] {
				driver.reset();
				journal.reset();
			});
		}
		host.stop();
		std::filesystem::remove_all(directory);
	}
};
void Sink::operator()(GroupId g, Send n) { send_message(*member->host.transport, 0, g, member->host.node, n.peer, n); }
void Sink::operator()(GroupId g, Committed n) {
	if (n.entries.empty())
		return;
	member->host.post(0, [m = member, g, last = n.entries.back().index] {
		if (m->driver)
			m->driver->applied(g, Applied{last});
	});
}
task::task<void> transferring(Driver<Sink> *d, GroupId g, NodeId target) { co_await d->transfer_leadership(g, target); }

void rotate() {
	const char *c = "rotate";
	const GroupId g = groups_on(1, 0, 1)[0];
	Member one(1, "graceful-rotate-node"), two(2, "graceful-rotate-node");
	const auto peers = addresses({&one.host, &two.host});
	one.open(peers, g);
	two.open(peers, g);
	auto leader = [&] {
		for (auto *m : {&one, &two})
			if (auto s = m->state(g); s && s->role == Role::Leader)
				return m->host.node;
		return NodeId{0};
	};
	check(c, until([&] { return leader() != 0; }, 20s), "the group elects");
	for (int tries = 0; leader() != 2 && tries < 50; ++tries) {
		if (leader() == 1)
			one.host.post(0, [&] { task::spawn(task::scheduler_ref::of(one.host.loops[0]->scheduler), transferring(one.driver.get(), g, 2)); });
		std::this_thread::sleep_for(200ms);
	}
	check(c, leader() == 2, "host 2 leads");
	check(c, until([&] {
		auto a = one.state(g), b = two.state(g);
		return a && b && a->resting && b->resting && a->leader == 2;
	}, 10s), "both replicas rest, host 1 following host 2");
	const auto before = one.state(g);
	const auto gone_before = one.gone.count.load() + two.gone.count.load();
	const auto links_before = one.host.transport->stats(0).links.load();
	std::atomic<int> applied{0};
	const auto at = steady::now();
	two.host.transport->reload(context("two"), {.rotate = true, .applied = [&] { ++applied; }});
	check(c, until([&] { return applied.load() == 1; }, 5s), "host 2 rotates");
	check(c, until([&] { return one.host.transport->stats(0).links.load() > links_before; }, 5s), "host 1's Control link is up again");
	std::this_thread::sleep_for(3s - (steady::now() - at));
	const auto after = one.state(g);
	std::printf("rotate: node gone %llu at host 1, %llu at host 2; host 1's follower term %llu -> %llu, leader %llu -> %llu; "
				"host 2 rotated %llu\n",
				(unsigned long long)one.gone.count.load(), (unsigned long long)two.gone.count.load(), (unsigned long long)before->term,
				(unsigned long long)after->term, (unsigned long long)before->leader, (unsigned long long)after->leader,
				(unsigned long long)two.host.transport->stats(0).rotated.load());
	check(c, two.host.transport->stats(0).rotated.load() >= 1, "host 2's Control link moved");
	check(c, one.gone.count.load() + two.gone.count.load() == gone_before, "A1: no host reports the other gone");
	check(c, after && after->term == before->term && after->leader == 2 && after->role == Role::Follower,
		  "A1: host 1's follower keeps its term and leader");
}

// Host 1 sends one control frame to host 2, so Control links; on_node_gone counts at both.
// While `refusing` holds, both hosts refuse every hello: an acceptor starts its link before the
// dialer checks the reply, so a refusal at one end alone makes its own redials links at the other,
// each aborted at once, a failed link that end reports gone.
struct Linked {
	std::atomic<bool> refusing{false};
	Host one{1, 1}, two{2, 1};
	Gone gone_one, gone_two;
	std::atomic<std::uint64_t> delivered{0};
	GroupId g = groups_on(1, 0, 1)[0];
	Linked() {
		const auto peers = addresses({&one, &two});
		one.open(peers, short_dead_after(&refusing));
		two.open(peers, short_dead_after(&refusing));
		one.stores({g});
		two.stores({g});
		one.transport->on_node_gone(0, [this](NodeId) { gone_one.report(); });
		two.transport->on_node_gone(0, [this](NodeId) { gone_two.report(); });
		two.transport->on_deliver(0, [this](const Received &) {
			++delivered;
			return true;
		});
		one.start();
		two.start();
		one.post(0, [this] { one.transport->send(0, LinkLane::Control, FrameKind::control, {g, 1, 2}, 2, "frame"); });
	}
	bool linked() { return one.control(2, [&] { return one.transport->linked(0, 2, LinkLane::Control); }); }
	// Host 1's Control links at the close: none comes up while the hosts refuse.
	std::uint64_t links = 0;
	bool none_up() { return one.transport->stats(0).links.load() == links; }
	// The hosts refuse every hello, then host 2's rotating reload closes Control gracefully; true once
	// host 1's end of it is down, `since` (both reports' clock) at the reload.
	bool close() {
		refusing = true;
		links = one.transport->stats(0).links.load();
		gone_one.since = gone_two.since = steady::now();
		two.transport->reload(context("two"), {.rotate = true});
		return until([&] { return !linked(); }, 5s);
	}
};

void stopped() {
	const char *c = "stopped";
	Lag lag;
	Linked l;
	check(c, until([&] { return l.delivered.load() == 1 && l.linked(); }, 10s), "Control links");
	check(c, l.close(), "host 1's Control link closes");
	l.two.stop();  // no listener
	const std::int64_t dead_after = 1500, redial = 200;
	check(c, until([&] { return l.gone_one.count.load() != 0; }, std::chrono::milliseconds(3 * dead_after)), "A2: host 1 reports host 2 gone");
	std::this_thread::sleep_for(std::chrono::milliseconds(dead_after + 500));  // no second report
	check(c, l.none_up(), "no Control link while the hosts refuse");
	const auto worst = std::int64_t(lag.stop());
	const auto at = l.gone_one.first_ms.load();
	std::printf("stopped: host 1 reported host 2 gone %llu time(s), %lld ms after the close (dead_after %lld, redial %lld, lag %lld ms)\n",
				(unsigned long long)l.gone_one.count.load(), (long long)at, (long long)dead_after, (long long)redial, (long long)worst);
	check(c, l.gone_one.count.load() == 1, "A2: one report");
	check(c, at >= dead_after, "A2: not before dead_after past the close");
	check(c, at <= dead_after + redial + worst + 500, "A2: within dead_after, a redial spacing and the lag of the close");
	l.one.stop();
}

void back() {
	const char *c = "back";
	Linked l;
	check(c, until([&] { return l.delivered.load() == 1 && l.linked(); }, 10s), "Control links");
	const auto links = l.one.transport->stats(0).links.load();
	check(c, l.close(), "host 1's Control link closes");
	std::this_thread::sleep_for(750ms);  // half of dead_after: the redials are refused
	const auto refused = l.one.control(2, [&] { return l.one.transport->link_stats(0).boot_refused; });
	const bool none_up = l.none_up();
	l.refusing = false;
	check(c, until([&] { return l.linked(); }, 3s), "host 1's Control link is up again");
	std::this_thread::sleep_for(2s);  // past the close's dead_after
	std::printf("back: %llu of host 1's hellos refused; host 1 Control links %llu -> %llu; node gone %llu at host 1, %llu at host 2\n",
				(unsigned long long)refused, (unsigned long long)links, (unsigned long long)l.one.transport->stats(0).links.load(),
				(unsigned long long)l.gone_one.count.load(), (unsigned long long)l.gone_two.count.load());
	check(c, refused >= 1, "host 1 redialed while host 2 refused");
	check(c, none_up, "no Control link while the hosts refuse");
	check(c, l.gone_one.count.load() == 0 && l.gone_two.count.load() == 0, "A2: back within dead_after, no host reports the other gone");
	l.one.stop();
	l.two.stop();
}

// A loopback listener on `port` that never accepts: a dial to it connects and its TLS handshake
// waits for an answer that never comes. -1 when the port cannot be bound.
int silent_listener(std::uint16_t port) {
	const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
	const int yes = 1;
	::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof yes);
	sockaddr_in a{};
	a.sin_family = AF_INET;
	a.sin_port = htons(port);
	a.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
	if (::bind(fd, reinterpret_cast<sockaddr *>(&a), sizeof a) == 0 && ::listen(fd, 16) == 0)
		return fd;
	::close(fd);
	return -1;
}

void hang() {
	const char *c = "hang";
	Lag lag;
	Linked l;
	check(c, until([&] { return l.delivered.load() == 1 && l.linked(); }, 10s), "Control links");
	const auto port = l.two.port();
	check(c, l.close(), "host 1's Control link closes");
	l.two.stop();
	int fd = -1;
	check(c, until([&] { return (fd = silent_listener(port)) >= 0; }, 1s), "a silent listener holds host 2's port");
	const auto listening_ms = std::int64_t(ms_since(l.gone_one.since));
	const std::int64_t dead_after = 1500, redial = 200;
	// Every wait stays under the 5 s handshake deadline, so a dial is still in flight at the deadline.
	check(c, until([&] { return l.gone_one.count.load() != 0; }, std::chrono::milliseconds(dead_after + 2000)), "A2: host 1 reports host 2 gone");
	std::this_thread::sleep_for(std::chrono::milliseconds(4000) - (steady::now() - l.gone_one.since));  // no second report
	check(c, l.none_up(), "no Control link while the hosts refuse");
	const auto worst = std::int64_t(lag.stop());
	const auto at = l.gone_one.first_ms.load();
	std::printf("hang: listener up %lld ms after the close; host 1 reported host 2 gone %llu time(s), %lld ms after the close "
				"(dead_after %lld, redial %lld, lag %lld ms)\n",
				(long long)listening_ms, (unsigned long long)l.gone_one.count.load(), (long long)at, (long long)dead_after,
				(long long)redial, (long long)worst);
	check(c, listening_ms < dead_after - redial, "the listener is up a redial before the deadline");
	check(c, l.gone_one.count.load() == 1, "A2: one report");
	check(c, at >= dead_after, "A2: not before dead_after past the close");
	check(c, at <= dead_after + redial + worst + 500, "A2: within dead_after, a redial spacing and the lag of the close");
	l.one.stop();
	::close(fd);
}
} // namespace

int main(int argc, char **argv) {
	if (argc != 3) {
		std::fprintf(stderr, "usage: %s <fixture dir> rotate|stopped|back|hang\n", argv[0]);
		return 2;
	}
#ifndef SO_NOSIGPIPE
	std::signal(SIGPIPE, SIG_IGN);  // the host's duty where SO_NOSIGPIPE is missing (connection.h)
#endif
	std::setvbuf(stdout, nullptr, _IOLBF, 0);
	fixture = argv[1];
	const std::string which = argv[2];
	if (which == "rotate")
		rotate();
	else if (which == "stopped")
		stopped();
	else if (which == "back")
		back();
	else if (which == "hang")
		hang();
	else
		return 2;
	std::printf("graceful %s: %s\n", which.c_str(), ok ? "passed" : "FAILED");
	return ok ? 0 : 1;
}

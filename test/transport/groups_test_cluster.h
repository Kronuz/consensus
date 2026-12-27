// The groups suite's consensus cluster: a Node of a Driver per group over the host transport, its sink, snapshots and checkpoints
#pragma once

#include "groups_test_support.h"

namespace groups_test_detail {
// Nodes of L loops over one journal host, a Driver per loop, the Drivers' Sends over the
// transport; the membership the transport's per-frame rule reads is the Driver's.
inline const j::TurnLogOptions turn_options{16 * 1024, 1024, 1, 4, 4096};
inline j::AdmissionLimits admission{{256u << 20, 8192}, {256 * 1024, 3}, {64u << 20, 4}, 32, 3};
inline std::atomic<NodeId> cut{0};  // a node whose frames, both ways, every node refuses
inline bool snapshots = false;      // groups install snapshots (the install case)
inline std::size_t image_filler = 150'000;  // an image spans three 64 KiB chunks
inline std::uint64_t image_cap = 1 << 20;   // SnapshotLimits::application_bytes
inline bool keep_images = false;            // a node keeps the bytes of the image it activates
inline std::uint64_t snapshot_timeout = 3000;  // a transfer whose frame the cut refused starts over within the case

struct Node;
inline std::function<void(Node &)> before_start;  // before a Node's transport starts: handlers are set then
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
inline task::task<void> proposing(Driver<GroupSink> *d, GroupId g, std::string command) {
	auto placed = co_await d->propose(g, std::move(command));
	co_await d->committed(g, placed);
}
inline task::task<void> changing(Driver<GroupSink> *d, GroupId g, Membership next) {
	auto placed = co_await d->change_membership(g, std::move(next));
	co_await d->committed(g, placed);
}
inline task::task<void> transferring(Driver<GroupSink> *d, GroupId g, NodeId target) { co_await d->transfer_leadership(g, target); }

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
inline void GroupSink::operator()(GroupId g, Send n) { send_message(*node->host.transport, loop, g, node->host.node, n.peer, n); }
inline void GroupSink::operator()(GroupId, SnapshotReleased n) {
	node->transfers_timed_out += n.reason == SnapshotReleaseReason::TimedOut;
}
inline void GroupSink::operator()(GroupId g, SendTransfer n) {
	++node->transfer_frames;
	// The transport routes by node; each incarnation here is its node.
	send_transfer(*node->host.transport, loop, g, node->host.node, n.peer, n.peer, n.frame);
}
// The application answers on the loop, from the Sink: the calls only queue.
inline void GroupSink::operator()(GroupId g, ValidateImage n) {
	++node->validations;
	auto commands = Node::commands_of(n.image);
	auto &d = node->per[loop]->driver;
	commands ? d->validated(g, n.token) : d->validation_failed(g, n.token);
}
inline void GroupSink::operator()(GroupId g, ActivateImage n) {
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
inline void GroupSink::operator()(GroupId g, Committed n) {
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
inline bool commit_everywhere(std::vector<Node *> nodes, GroupId g, const std::string &command, std::uint64_t limit_ms) {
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

// A checkpoint of what node `n`'s application applied, once its group acknowledged all of it.
inline task::task<void> checkpointing(Driver<GroupSink> *d, GroupId g, Placement at, std::string image) {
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
inline bool checkpoint(Node &n, GroupId g) {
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

// consensus-rotate C11 (and N14 with `hold_reads`): install's transfer, of a 64 MiB image, with a
// call from the leader to node 3 held on their Bulk link, across a rotating reload at the leader
// or at node 3 (`at_receiver`) mid-transfer.
inline std::uint64_t sum_of(Node &n, std::atomic<std::uint64_t> HostTransportStats::*counter) {
	std::uint64_t sum = 0;
	for (std::uint32_t k = 0; k != n.host.loops.size(); ++k)
		sum += n.host.transport->stats(k).*counter;
	return sum;
}
}  // namespace groups_test_detail

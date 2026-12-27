// Groups cases on rotation: install's transfer across a rotating reload at the sender or the receiver
#include "groups_test_support.h"
#include "groups_test_cluster.h"

using namespace groups_test_detail;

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

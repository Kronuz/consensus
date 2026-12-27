// HostTransport's RPC lane on Bulk (docs/mechanisms/rpc-lane.md): calls, their tables and placement, drains and hand-backs, holds and deadlines
#pragma once

#include "host_transport.h"

namespace kronuz::consensus::transport {

inline void HostTransport::handle(rpc::MethodId method, Serve serve) {
	if (!method || (method == fetch_method && options_.rpc.reader))
		throw std::invalid_argument("host transport: method 0, or 1 with a fetch reader");
	serves_[method] = std::move(serve);
}

inline RpcCall HostTransport::call(kronuz::consensus::NodeId node, rpc::MethodId method, rpc::CallOptions options, std::string request,
			 rpc::Events events) {
	return place(node, method, std::move(options), std::move(request), std::move(events), false);
}

inline std::size_t HostTransport::sendable(RpcCall c) const {
	const auto *lane = lane_of(c);
	return lane ? lane->sendable(handle_of(c)) : 0;
}

inline void HostTransport::write(RpcCall c, std::string bytes, bool end) {
	if (auto *lane = lane_of(c))
		lane->send(handle_of(c), std::move(bytes), end);
}

inline void HostTransport::consume(RpcCall c, std::size_t n) {
	if (auto *lane = lane_of(c))
		lane->consume(handle_of(c), n);
}

inline void HostTransport::total(RpcCall c, std::uint64_t total) {
	if (auto *lane = lane_of(c))
		lane->total(handle_of(c), total);
}

inline void HostTransport::stop(RpcCall c, rpc::Code code, std::string_view text) {
	auto &here = loops_[bulk_loop_of_node(c.node)];
	const auto it = here.rpc.find(c.node);
	if (it == here.rpc.end() || !it->second.calls.contains(c.id))
		return;
	if (auto *lane = lane_of(c))
		return lane->stop(handle_of(c), code, text);
	auto &pending = it->second.pending;  // not yet on a connection: it ends here alone
	const auto p = std::find_if(pending.begin(), pending.end(), [&](const Pending &p) { return p.id == c.id; });
	if (p == pending.end())
		return;
	auto done = std::move(p->call.events.done);
	pending.erase(p);
	done({code == rpc::Code::deadline_exceeded ? rpc::Outcome::timed_out : rpc::Outcome::cancel, std::uint32_t(code),
		  std::string(text.substr(0, rpc::text_bytes))});
}

inline void HostTransport::hold(kronuz::consensus::NodeId node) {
	const auto k = bulk_loop_of_node(node);
	if (loops_[k].stopping || !loops_[k].links->routed(node))
		return;
	++loops_[k].rpc[node].holds;
	pump(k, node, LinkLane::Bulk);
	arm(k, node);
}

inline void HostTransport::release(kronuz::consensus::NodeId node) {
	const auto k = bulk_loop_of_node(node);
	auto &peer = loops_[k].rpc[node];
	if (peer.holds && !--peer.holds)
		arm(k, node);
}

inline rpc::Clock::duration HostTransport::late_rule(rpc::Clock::duration late, rpc::Clock::duration timeout) {
	const auto ns = [](rpc::Clock::duration d) { return std::uint64_t(std::max<std::int64_t>(0, std::chrono::nanoseconds(d).count())); };
	return std::chrono::duration_cast<rpc::Clock::duration>(std::chrono::nanoseconds(late_extension(ns(late), ns(timeout))));
}

inline auto HostTransport::RpcPeer::table_of(const Link &link) -> Table * {
	if (current.link == &link)
		return &current;
	for (auto &t : retired)
		if (t.link == &link)
			return &t;
	return nullptr;
}

inline bool HostTransport::RpcPeer::is_retired(const Link &link) const {
	return std::any_of(retired.begin(), retired.end(), [&](const Table &t) { return t.link == &link; });
}

inline rpc::Lane *HostTransport::rpc_lane(std::uint32_t k, const Link &link) {
	const auto it = loops_[k].rpc.find(link.peer);
	auto *t = it != loops_[k].rpc.end() ? it->second.table_of(link) : nullptr;
	return t ? t->lane.get() : nullptr;
}

inline const rpc::Lane *HostTransport::lane_of(RpcCall c) const {
	const auto &here = loops_[bulk_loop_of_node(c.node)];
	const auto it = here.rpc.find(c.node);
	if (it == here.rpc.end())
		return nullptr;
	const auto call = it->second.calls.find(c.id);
	return call != it->second.calls.end() && call->second.handle ? call->second.on : nullptr;
}

inline std::function<void(const rpc::Status &)> HostTransport::ending(std::uint32_t k, RpcCall c, std::function<void(const rpc::Status &)> done) {
	return [this, k, c, done = std::move(done)](const rpc::Status &status) {
		auto &here = loops_[k];
		if (auto it = here.rpc.find(c.node); it != here.rpc.end())
			it->second.calls.erase(c.id);
		++here.lane_stats.outcomes[std::size_t(status.outcome)];
		if (done)
			done(status);
		arm(k, c.node);  // the last call's end starts lane_idle
	};
}

inline RpcCall HostTransport::place(kronuz::consensus::NodeId node, rpc::MethodId method, rpc::CallOptions options, std::string request,
			  rpc::Events events, bool again) {
	const auto total = options.total.value_or(request.size());
	if (!method || request.size() > rpc::chunk_bytes || !options.window || request.size() > total)
		throw std::invalid_argument("host transport: rpc call");
	const auto k = bulk_loop_of_node(node);
	auto &here = loops_[k];
	const RpcCall c{node, ++here.rpc_ids};
	++here.lane_stats.calls;
	events.done = ending(k, c, std::move(events.done));
	if (here.stopping || !here.links->routed(node)) {
		events.done({rpc::Outcome::not_connected});
		return c;
	}
	if (here.draining) {
		events.done({rpc::Outcome::not_processed});
		return c;
	}
	auto &peer = here.rpc[node];
	peer.calls[c.id] = {};
	if (peer.current.lane && !peer.current.lane->draining())
		begin(peer, c.id, {method, std::move(options), std::move(request), std::move(events)}, again);
	else
		peer.pending.push_back({c.id, {method, options, std::move(request), std::move(events)},
								options.deadline - rpc::Clock::now(), false, again});
	pump(k, node, LinkLane::Bulk);
	arm(k, node);
	return c;
}

inline void HostTransport::begin(RpcPeer &peer, std::uint64_t id, Made made, bool again) {
	auto *on = peer.current.lane.get();
	const auto h = on->call(made.method, std::move(made.options), std::move(made.request), std::move(made.events));
	if (auto it = peer.calls.find(id); it != peer.calls.end())
		it->second = {on, h, again, it->second.unread};
}

inline void HostTransport::fail(RpcPeer &peer, rpc::Outcome outcome) {
	auto pending = std::move(peer.pending);
	peer.pending.clear();
	for (auto &p : pending)
		p.call.events.done({p.again ? rpc::Outcome::connection_aborted : outcome});
}

inline void HostTransport::fail_again(RpcPeer &peer) {
	std::vector<rpc::Events> ended;
	std::erase_if(peer.pending, [&](Pending &p) {
		if (p.again)
			ended.push_back(std::move(p.call.events));
		return p.again;
	});
	for (auto &events : ended)
		events.done({rpc::Outcome::connection_aborted});
}

inline void HostTransport::open_rpc(std::uint32_t k, const Link &link, bool moved) {
	auto &peer = loops_[k].rpc[link.peer];
	if (peer.current.link)
		close_table(peer, *peer.current.link);  // none counts when Links takes a new link
	peer.current.link = &link;
	peer.redial.reset();
	peer.idle.reset();
	if (!link.rpc)
		return fail(peer, rpc::Outcome::protocol_not_supported);
	auto options = options_.rpc.lane;
	options.version = link.rpc;
	options.late = late_rule;
	const auto node = link.peer;
	peer.current.lane = std::make_unique<rpc::Lane>(
		link.dialed, rpc::Pools{serving_, calling_, outgoing_}, options,
		[this, k, &link](const rpc::Incoming &in) { return accept_rpc(k, link, in); },
		[this, k](std::function<void()> f) { on(k, std::move(f)); }, [this, k, node] { rpc_ready(k, node); });
	peer.current.lane->on_requeue(
		[this, k, node, lane = peer.current.lane.get()](rpc::Requeued r) { requeued(k, node, *lane, std::move(r)); });
	if (!moved) {
		auto pending = std::move(peer.pending);
		peer.pending.clear();
		for (auto &p : pending)
			if (peer.current.lane)
				begin(peer, p.id, std::move(p.call), p.again);
	}
	if (loops_[k].draining)
		start_drain(k, node, link, options_.rpc.drain_deadline);
	arm(k, node);
}

inline void HostTransport::requeued(std::uint32_t k, kronuz::consensus::NodeId node, const rpc::Lane &lane, rpc::Requeued r) {
	auto &here = loops_[k];
	auto &peer = here.rpc[node];
	const auto it = std::find_if(peer.calls.begin(), peer.calls.end(),
								 [&](const auto &c) { return c.second.on == &lane && c.second.handle == r.handle; });
	if (it == peer.calls.end())
		return r.events.done({rpc::Outcome::not_processed});  // no place of its own: never dropped
	const auto id = it->first;
	if (here.stopping || !here.links->routed(node) || here.draining)
		return r.events.done({here.draining && !here.stopping ? rpc::Outcome::not_processed : rpc::Outcome::not_connected});
	if (r.unread && std::exchange(it->second.unread, true))
		return r.events.done({rpc::Outcome::not_processed});
	++here.lane_stats.requeued;
	it->second.on = nullptr;
	it->second.handle = 0;
	Made made{r.method, r.options, std::move(r.request), std::move(r.events)};
	if (peer.current.lane && !peer.current.lane->draining())
		return begin(peer, id, std::move(made), it->second.again);
	peer.pending.push_back({id, std::move(made), r.options.deadline - rpc::Clock::now(), false, it->second.again});
	arm(k, node);  // its deadline, and the redial
}

inline void HostTransport::start_drain(std::uint32_t k, kronuz::consensus::NodeId node, const Link &link, std::chrono::milliseconds by,
				 bool rotating) {
	auto &here = loops_[k];
	auto &peer = here.rpc[node];
	auto *t = peer.table_of(link);
	if (!t || !t->lane || t->drain_by)
		return;
	++here.lane_stats.drains;
	DIAG(here.links->pins().local(), "start_drain k%u id%08x rotating=%d", k, DIAG_LID(link), rotating);
	peer.idle.reset();
	t->rotating = rotating;
	t->drain_by = rpc::Clock::now() + by;
	auto *lane = t->lane.get();
	retire(k, node, link);
	lane->drain();
	rpc_ready(k, node);
	if (!here.draining && (rotating || waiting(k, node)))  // a rotation dials its replacement at once
		pump(k, node, LinkLane::Bulk);
	arm(k, node);
}

inline void HostTransport::retire(std::uint32_t k, kronuz::consensus::NodeId node, const Link &link) {
	auto &peer = loops_[k].rpc[node];
	if (peer.current.link != &link)
		return;
	peer.retired.push_back(std::move(peer.current));
	peer.current = {};
	loops_[k].links->supersede(link);
}

inline bool HostTransport::lane_idle(std::uint32_t k, kronuz::consensus::NodeId node, const RpcPeer &peer) const {
	if (!peer.current.lane || peer.holds || !peer.calls.empty() || !peer.pending.empty())
		return false;
	const auto it = loops_[k].lanes.find({node, LinkLane::Bulk});
	return it != loops_[k].lanes.end() && it->second.link == peer.current.link && !it->second.grouped;
}

inline void HostTransport::close_table(RpcPeer &peer, const Link &link) {
	Table t;
	if (peer.current.link == &link) {
		t = std::move(peer.current);
		peer.current = {};
		peer.idle.reset();
	} else if (const auto it = std::find_if(peer.retired.begin(), peer.retired.end(), [&](const Table &r) { return r.link == &link; });
			   it != peer.retired.end()) {
		t = std::move(*it);
		peer.retired.erase(it);
	}
	if (t.lane)
		t.lane->close();
}

inline void HostTransport::close_tables(RpcPeer &peer) {
	if (peer.current.link)
		close_table(peer, *peer.current.link);
	while (!peer.retired.empty())
		close_table(peer, *peer.retired.front().link);
}

inline std::optional<rpc::Events> HostTransport::accept_rpc(std::uint32_t k, const Link &link, const rpc::Incoming &in) {
	const auto serve = serves_.find(in.method);
	if (serve == serves_.end())
		return std::nullopt;
	auto &here = loops_[k];
	const auto node = link.peer;
	const RpcCall c{node, ++here.rpc_ids};
	auto &peer = here.rpc[node];
	peer.calls[c.id] = {rpc_lane(k, link), in.handle};
	std::optional<rpc::Events> events;
	try {
		events = serve->second(c, in);
	} catch (...) {
		peer.calls.erase(c.id);
		throw;  // the call table fails the call alone (handler_failed)
	}
	if (!events) {
		peer.calls.erase(c.id);
		return std::nullopt;
	}
	++here.lane_stats.served;
	events->done = ending(k, c, std::move(events->done));
	return events;
}

inline void HostTransport::rpc_ready(std::uint32_t k, kronuz::consensus::NodeId node) {
	auto &peer = loops_[k].rpc[node];
	if (std::exchange(peer.feeding, true))
		return;
	on(k, [this, k, node] {
		loops_[k].rpc[node].feeding = false;
		feed_all(k, loops_[k].lanes[{node, LinkLane::Bulk}]);
	});
}

inline std::size_t HostTransport::put_rpc(std::uint32_t k, Connection &connection, rpc::Outgoing out) {
	connection.send(out.bytes);
	auto &stats = loops_[k].lane_stats;
	++stats.frames_out;
	stats.bytes_out += out.bytes.size();
	return out.bytes.size();  // the frame's charge returns here, at the connection's queue
}

inline void HostTransport::rpc_arrived(std::uint32_t k, const Link &link, std::string_view frame) {
	auto &here = loops_[k];
	auto *lane = link.lane == LinkLane::Bulk ? rpc_lane(k, link) : nullptr;
	if (lane) {
		++here.lane_stats.frames_in;
		here.lane_stats.bytes_in += frame.size();
		try {
			lane->receive(frame);
			// The peer's Drain: the link stops counting here too, and the replacement takes new calls (D2).
			if (auto &peer = here.rpc[link.peer]; peer.current.link == &link && peer.current.lane->draining()) {
				retire(k, link.peer, link);
				if (waiting(k, link.peer))
					pump(k, link.peer, LinkLane::Bulk);
			}
			return arm(k, link.peer);
		} catch (...) {
			close_table(here.rpc[link.peer], link);  // D3: a frame that breaks a rule closes the connection
		}
	}
	++here.stats.malformed;
	link.connection->abort();
}

inline void HostTransport::arm(std::uint32_t k, kronuz::consensus::NodeId node) {
	auto &here = loops_[k];
	auto &peer = here.rpc[node];
	if (!lane_idle(k, node, peer))
		peer.idle.reset();
	else if (!peer.idle)
		peer.idle = rpc::Clock::now() + options_.rpc.idle;
	auto next = peer.current.lane ? peer.current.lane->next_deadline() : std::nullopt;
	const auto sooner = [&](const std::optional<rpc::Clock::time_point> &at) {
		if (at && (!next || *at < *next))
			next = at;
	};
	sooner(peer.idle);
	for (const auto &t : peer.retired) {
		sooner(t.lane ? t.lane->next_deadline() : std::nullopt);
		sooner(t.drain_by);
	}
	for (auto &p : peer.pending)
		if (!next || p.call.options.deadline < *next)
			next = p.call.options.deadline;
	if (peer.redial && (!next || *peer.redial < *next))
		next = peer.redial;
	if (!next || here.stopping || (peer.armed && *peer.armed <= *next))
		return;
	if (!peer.timer)
		peer.timer = std::make_unique<asio::steady_timer>(here.at.executor);
	peer.armed = next;
	peer.timer->expires_at(*next);
	peer.timer->async_wait([this, k, node](asio::error_code error) {
		if (!error)
			expire_rpc(k, node);
	});
}

inline void HostTransport::expire_rpc(std::uint32_t k, kronuz::consensus::NodeId node) {
	auto &peer = loops_[k].rpc[node];
	const auto now = rpc::Clock::now();
	peer.armed.reset();
	std::vector<rpc::Events> due;
	std::erase_if(peer.pending, [&](Pending &p) {
		if (p.call.options.deadline <= now && !p.extended)
			if (const auto more = late_rule(now - p.call.options.deadline, p.timeout); more > rpc::Clock::duration::zero()) {
				p.call.options.deadline = now + more;
				p.extended = true;
			}
		if (p.call.options.deadline > now)
			return false;
		due.push_back(std::move(p.call.events));
		return true;
	});
	for (auto &events : due)
		events.done({rpc::Outcome::timed_out});
	if (peer.current.lane)
		peer.current.lane->expire();
	std::vector<const Link *> late;  // retired tables past their drain_by
	for (auto &t : peer.retired) {
		if (t.lane)
			t.lane->expire();
		if (t.drain_by && *t.drain_by <= now) {
			t.drain_by = rpc::Clock::time_point::max();  // aborted once; it ends with its link
			if (std::exchange(t.rotating, false))
				loops_[k].stats.rotate_aborted += std::size_t(std::count_if(peer.calls.begin(), peer.calls.end(), [&](const auto &c) {
					return c.second.handle && c.second.on == t.lane.get();
				}));
			late.push_back(t.link);
		}
	}
	for (const auto *link : late)
		link->connection->abort();  // the drain's calls did not end in time
	if (peer.idle && *peer.idle <= now && lane_idle(k, node, peer))
		start_drain(k, node, *peer.current.link, options_.rpc.drain_deadline);
	if (peer.redial && *peer.redial <= now) {
		peer.redial.reset();
		if (waiting(k, node)) {
			pump(k, node, LinkLane::Bulk);
			if (const auto &lane = loops_[k].lanes[{node, LinkLane::Bulk}]; !counted(k, node, LinkLane::Bulk, lane) && !lane.dialing)
				peer.redial = now + std::chrono::milliseconds(10);  // the dial's own spacing has not passed
		}
	}
	arm(k, node);
}

}  // namespace kronuz::consensus::transport

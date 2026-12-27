// HostTransport's sending: a group's frames posted to their connection, the send bound, the lanes' rings, credit owed and repaid, and each connection's feed
#pragma once

#include "host_transport.h"

namespace kronuz::consensus::transport {

inline void HostTransport::send(std::uint32_t loop, LinkLane lane, FrameKind kind, Route route, kronuz::consensus::NodeId node,
		  std::string_view payload) {
	if (kind == FrameKind::credit)
		throw std::invalid_argument("host transport: credit is the transport's own");
	std::string frame;
	frame.reserve(frame_header + payload.size());
	frame.push_back(char(kind));
	for (auto value : {route.group, route.source, route.destination})
		kronuz::journal::put64(frame, value);
	frame.append(payload);
	auto &here = loops_.at(loop);
	const auto *stored = here.stored.find(route.group);
	const auto to = loop_of(node, lane);
	if (frame.size() > options_.links.connection.maximum_frame || !stored ||
		(to != loop && !hold_post(here, node, lane, route.group, kind == FrameKind::data, frame.size()))) {
		++here.stats.dropped;  // no connection carries it, no open, or past the send bound
		return;
	}
	here.out[to].push_back({node, lane, kind, route.group, std::move(frame), {options_.open_of(route.group), stored->serial}});
	if (!here.flushing) {
		here.flushing = true;
		asio::post(here.at.executor, [this, loop] { flush(loop); });
	}
}

inline void HostTransport::Frames::pop_front() {
	if (++head == v.size()) {
		std::vector<std::string>().swap(v);
		head = 0;
	} else if (head >= 16 && head * 2 >= v.size()) {
		v.erase(v.begin(), v.begin() + std::ptrdiff_t(head));
		head = 0;
	}
}

inline void HostTransport::flush(std::uint32_t k) {
	auto &here = loops_[k];
	here.flushing = false;
	for (std::uint32_t to = 0; to != loops_.size(); ++to) {
		if (here.out[to].empty())
			continue;
		auto frames = std::move(here.out[to]);
		here.out[to].clear();
		if (to == k) {
			enqueue(to, std::move(frames));
			continue;
		}
		std::vector<Posted> runs;
		for (const auto &f : frames) {
			if (runs.empty() || runs.back().node != f.node || runs.back().lane != f.lane || runs.back().group != f.group)
				runs.push_back({f.node, f.lane, f.group});
			if (f.kind == FrameKind::data)
				runs.back().data += f.frame.size();
			else
				++runs.back().frames;
		}
		on(to, [this, k, to, frames = std::move(frames), runs = std::move(runs)]() mutable {
			enqueue(to, std::move(frames));
			on(k, [this, k, runs = std::move(runs)] { release_posts(k, runs); });
		});
	}
}

inline bool HostTransport::hold_post(Loop &here, kronuz::consensus::NodeId node, LinkLane lane, GroupId group, bool data, std::size_t bytes) {
	auto &table = here.posted[{node, lane}];
	auto &held = table[group];
	if (data ? held.data && held.data + bytes > options_.data_queue : held.frames >= options_.control_queue) {
		if (release(table, group, 0, 0))
			here.posted.erase({node, lane});
		return false;
	}
	if (data)
		held.data += bytes;
	else
		++held.frames;
	return true;
}

inline void HostTransport::release_posts(std::uint32_t k, const std::vector<Posted> &runs) {
	auto &posted = loops_[k].posted;
	for (const auto &r : runs)
		if (const auto it = posted.find({r.node, r.lane}); it != posted.end() && release(it->second, r.group, r.data, r.frames))
			posted.erase(it);
}

inline bool HostTransport::release(GroupTable<Held> &table, GroupId group, std::uint64_t data, std::uint32_t frames) {
	if (auto *held = table.find(group)) {
		held->data -= std::min(held->data, data);
		held->frames -= std::min(held->frames, frames);
		if (!held->data && !held->frames)
			table.erase(group);
	}
	return table.empty();
}

inline bool HostTransport::data_ready(const Active &a) const noexcept {
	return !a.data.empty() && (!a.outstanding || a.outstanding + a.data.front().size() <= options_.window);
}

inline void HostTransport::push(Lane &lane, int ring, GroupId id, Active &a) {
	if (a.in & (1u << ring))
		return;
	a.in |= std::uint8_t(1u << ring);
	auto &r = lane.rings[ring];
	if (r.size++)
		lane.active.find(r.tail)->next[ring] = id;
	else
		r.head = id;
	r.tail = id;
}

inline auto HostTransport::pop(Lane &lane, int ring, HostTransportStats &stats) -> std::pair<GroupId, Active *> {
	auto &r = lane.rings[ring];
	const auto id = r.head;
	auto *a = lane.active.find(id);
	++stats.visited;
	a->in &= std::uint8_t(~(1u << ring));
	if (--r.size)
		r.head = a->next[ring];
	return {id, a};
}

inline void HostTransport::settle(Lane &lane, GroupId id, const Active &a) {
	if (!a.in && a.control.empty() && a.data.empty() && !a.outstanding)
		lane.active.erase(id);
}

inline void HostTransport::drop(Loop &here, Lane &lane) {
	for (auto &[id, a] : lane.active) {
		here.stats.dropped += a.control.size() + a.data.size();
		here.stats.uncredited -= a.outstanding;
	}
	lane.active.clear();
	for (auto &r : lane.rings)
		r = {};
}

inline void HostTransport::owe(Lane &lane, std::vector<Owed> owed, HostTransportStats &stats) {
	const auto held = lane.owed.held();
	stats.unanswered += lane.owed.add(std::move(owed), options_.closes);
	stats.owed += lane.owed.held();
	stats.owed -= held;
}

inline void HostTransport::reset(Lane &lane, HostTransportStats &stats) {
	lane.opened.clear();
	lane.arriving.clear();
	lane.grouped = false;
	stats.owed -= lane.owed.held();
	lane.owed.clear();
	for (auto &r : lane.rings)
		r = {};
	for (auto &[id, a] : lane.active) {
		stats.uncredited -= a.outstanding;
		a.outstanding = 0;
		a.in = 0;
	}
	std::vector<GroupId> idle;
	for (auto &[id, a] : lane.active) {
		if (!a.control.empty())
			push(lane, control_ring, id, a);
		if (data_ready(a))
			push(lane, data_ring, id, a);
		if (!a.in && a.control.empty() && a.data.empty())
			idle.push_back(id);
	}
	for (auto id : idle)
		lane.active.erase(id);
}

inline void HostTransport::enqueue(std::uint32_t k, std::vector<Outgoing> frames) {
	auto &here = loops_[k];
	std::vector<std::pair<kronuz::consensus::NodeId, LinkLane>> touched;
	for (auto &f : frames) {
		auto &lane = here.lanes[{f.node, f.lane}];
		auto &a = lane.active[f.group];
		const bool data = f.kind == FrameKind::data;
		a.open = f.open;
		if (data ? a.queued && a.queued + f.frame.size() > options_.data_queue : a.control.size() >= options_.control_queue) {
			++here.stats.dropped;
		} else {
			a.queued += data ? f.frame.size() : 0;
			(data ? a.data : a.control).push_back(std::move(f.frame));
			if (!data || data_ready(a))
				push(lane, data ? data_ring : control_ring, f.group, a);
		}
		settle(lane, f.group, a);
		if (touched.empty() || touched.back() != std::pair{f.node, f.lane})
			touched.emplace_back(f.node, f.lane);
	}
	for (auto &[node, lane] : touched)
		pump(k, node, lane);
}

inline bool HostTransport::counted(std::uint32_t k, kronuz::consensus::NodeId node, LinkLane which, const Lane &lane) {
	const auto counts = [&](const Link *link) {
		if (which != LinkLane::Bulk)
			return true;
		const auto it = loops_[k].rpc.find(node);
		return it == loops_[k].rpc.end() || !it->second.is_retired(*link);
	};
	if (lane.link && counts(lane.link))
		return true;
	return std::any_of(lane.later.begin(), lane.later.end(), [&](const Later &l) { return counts(l.link); });
}

inline void HostTransport::pump(std::uint32_t k, kronuz::consensus::NodeId node, LinkLane which) {
	auto &here = loops_[k];
	auto &lane = here.lanes[{node, which}];
	feed_all(k, lane);
	if (counted(k, node, which, lane) || lane.dialing || here.stopping)
		return;
	if (const auto now = here.at.scheduler.now(); now < lane.dial_after) {
		// What waits on Bulk dials once the spacing passes, not at its calls' deadlines.
		if (false && which == LinkLane::Bulk && waiting(k, node) && !here.rpc[node].redial) {
			here.rpc[node].redial = rpc::Clock::now() + std::chrono::nanoseconds(lane.dial_after - now);
			arm(k, node);
		}
		return;
	}
	lane.dialing = true;
	task::spawn(here.at.scheduler, dial(*here.links, node, which),
				[this, k, node, which](std::exception_ptr, std::optional<Dialed> dialed) {
					auto &lane = loops_[k].lanes[{node, which}];
					lane.dialing = false;
					const auto now = loops_[k].at.scheduler.now();
					lane.lost_since = dialed == Dialed::lost ? (lane.lost_since ? lane.lost_since : now) : 0;
					if (counted(k, node, which, lane) || dialed == Dialed::up)
						return;
					lane.dial_after = now + std::uint64_t(std::chrono::nanoseconds(options_.redial).count());
					if (which != LinkLane::Bulk)
						return;  // Control's frames dial again with the group's next send (Raft resends)
					auto &peer = loops_[k].rpc[node];
					if (dialed != Dialed::lost)
						fail_again(peer);
					if (waiting(k, node)) {
						peer.redial = rpc::Clock::now() + options_.redial;  // calls wait to their deadlines
						arm(k, node);
					}
				});
}

inline bool HostTransport::waiting(std::uint32_t k, kronuz::consensus::NodeId node) {
	auto &here = loops_[k];
	const auto &peer = here.rpc[node];
	if (!peer.pending.empty() || peer.holds)
		return true;
	const auto it = here.lanes.find({node, LinkLane::Bulk});
	if (it == here.lanes.end() || it->second.active.empty() || !it->second.lost_since)
		return false;
	const auto window = std::chrono::nanoseconds(options_.links.connection.dead_after + options_.redial).count();
	return here.at.scheduler.now() - it->second.lost_since < std::uint64_t(window);
}

inline auto HostTransport::dial(Links &links, kronuz::consensus::NodeId node, LinkLane which) -> task::task<Dialed> {
	auto connection = co_await links.connect(node, which);
	if (!connection)
		co_return links.find(node, which) ? Dialed::lost : Dialed::failed;
	co_return co_await links.offer(node, which, std::move(connection)) ? Dialed::up : Dialed::lost;
}

inline std::size_t HostTransport::put(std::uint32_t k, Lane &lane, std::string_view frame) {
	lane.link->connection->send(frame);
	++loops_[k].stats.sent;
	return frame.size();
}

inline void HostTransport::feed(std::uint32_t k, Lane &lane) {
	auto &connection = *lane.link->connection;
	if (connection.queued() || connection.draining())
		return;
	auto &stats = loops_[k].stats;
	// D1: on Bulk the lane's small frames go first, and its chunks alternate with groups' data.
	rpc::Lane *calls = lane.link->lane == LinkLane::Bulk ? rpc_lane(k, *lane.link) : nullptr;
	for (std::size_t fed = 0; fed < options_.feed;) {
		if (calls && calls->small_ready()) {
			fed += put_rpc(k, connection, *calls->next());
			continue;
		}
		if (lane.rings[control_ring].size) {
			auto [id, a] = pop(lane, control_ring, stats);
			fed += open_first(k, lane, id, *a);
			const auto frame = std::move(a->control.front());
			a->control.pop_front();
			fed += put(k, lane, frame);
			if (!a->control.empty())
				push(lane, control_ring, id, *a);
			settle(lane, id, *a);
			continue;
		}
		if (!lane.owed.empty()) {
			fed += repay(k, lane, stats);
			continue;
		}
		if (calls && calls->chunk_ready() && (lane.lane_turn || !lane.rings[data_ring].size)) {
			fed += put_rpc(k, connection, *calls->next());
			lane.lane_turn = false;
			continue;
		}
		if (!lane.rings[data_ring].size)
			break;
		auto [id, a] = pop(lane, data_ring, stats);
		fed += open_first(k, lane, id, *a);
		const auto frame = std::move(a->data.front());
		a->data.pop_front();
		a->queued -= frame.size();
		a->outstanding += frame.size();
		stats.uncredited += frame.size();
		fed += put(k, lane, frame);
		lane.lane_turn = true;
		if (data_ready(*a))
			push(lane, data_ring, id, *a);
		settle(lane, id, *a);
	}
	if (calls && calls->drained() && !calls->small_ready() && !calls->chunk_ready()) {
		++loops_[k].lane_stats.retired;  // T8: what is queued, then close_notify
		connection.close();
	}
}

inline void HostTransport::feed_calls(std::uint32_t k, const Link &link) {
	auto &connection = *link.connection;
	auto *calls = connection.queued() || connection.draining() ? nullptr : rpc_lane(k, link);
	if (!calls)
		return;
	for (std::size_t fed = 0; fed < options_.feed && (calls->small_ready() || calls->chunk_ready());)
		fed += put_rpc(k, connection, *calls->next());
	if (calls->drained() && !calls->small_ready() && !calls->chunk_ready()) {
		++loops_[k].lane_stats.retired;
		connection.close();
	}
}

inline void HostTransport::feed_all(std::uint32_t k, Lane &lane) {
	if (lane.link)
		feed(k, lane);
	for (std::size_t i = 0; i < lane.later.size(); ++i)
		feed_calls(k, *lane.later[i].link);
}

inline void HostTransport::drained_out(std::uint32_t k, const Link &link) {
	auto &lane = loops_[k].lanes[{link.peer, link.lane}];
	if (lane.link == &link)
		feed(k, lane);
	else if (std::any_of(lane.later.begin(), lane.later.end(), [&](const Later &l) { return l.link == &link; }))
		feed_calls(k, link);
}

inline std::size_t HostTransport::repay(std::uint32_t k, Lane &lane, HostTransportStats &stats) {
	const auto held = lane.owed.held();
	const auto o = lane.owed.next();
	const auto id = o.group;
	++stats.visited;
	stats.owed += lane.owed.held();
	stats.owed -= held;
	std::size_t fed = 0;
	std::string frame;
	if (o.bytes) {
		frame.push_back(char(FrameKind::credit));
		kronuz::journal::put64(frame, id);
		kronuz::journal::put64(frame, o.bytes);
		fed += put(k, lane, frame);
	}
	if (o.close) {
		frame.assign(1, char(FrameKind::closed));
		kronuz::journal::put64(frame, id);
		fed += put(k, lane, frame);
	}
	return fed;
}

inline std::size_t HostTransport::open_first(std::uint32_t k, Lane &lane, GroupId group, const Active &a) {
	lane.grouped = true;
	auto &carried = lane.opened[group];
	if (carried == a.open.serial)
		return 0;
	carried = a.open.serial;
	return put(k, lane, encode_open(group, a.open.open));
}

}  // namespace kronuz::consensus::transport

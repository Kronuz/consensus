// HostTransport's links: a connection up, rotated, ended or promoted; a node gone and its confirmation; drain and stop
#pragma once

#include "host_transport.h"

namespace kronuz::consensus::transport {

inline bool HostTransport::linked(std::uint32_t loop, kronuz::consensus::NodeId node, LinkLane which) const {
	const auto it = loops_.at(loop).lanes.find({node, which});
	return it != loops_.at(loop).lanes.end() && it->second.link;
}

inline std::uint32_t HostTransport::wire(std::uint32_t loop, kronuz::consensus::NodeId node, LinkLane which) const {
	const auto it = loops_.at(loop).lanes.find({node, which});
	return it != loops_.at(loop).lanes.end() && it->second.link ? it->second.link->wire : 0;
}

inline void HostTransport::drain() {
	for (std::uint32_t k = 0; k != loops_.size(); ++k)
		asio::post(loops_[k].at.executor, [this, k] {
			auto &loop = loops_[k];
			loop.draining = true;
			for (auto &[node, peer] : loop.rpc) {
				fail(peer, rpc::Outcome::not_processed);
				if (peer.current.link)
					start_drain(k, node, *peer.current.link, options_.rpc.drain_deadline);
			}
		});
}

inline bool HostTransport::lanes_drained(std::uint32_t loop) const {
	for (auto &[node, peer] : loops_.at(loop).rpc)
		if (peer.current.link || !peer.retired.empty())
			return false;
	return true;
}

inline void HostTransport::stop() {
	for (std::uint32_t k = 0; k != loops_.size(); ++k)
		asio::post(loops_[k].at.executor, [this, k] {
			auto &loop = loops_[k];
			loop.stopping = true;
			loop.links->stop();
			for (auto &[node, peer] : loop.rpc) {
				if (peer.timer)
					peer.timer->cancel();
				fail(peer, rpc::Outcome::not_connected);
			}
			for (auto &[key, lane] : loop.lanes)
				if (lane.confirm)
					lane.confirm->cancel();
		});
}

inline void HostTransport::established(std::uint32_t k, const Link &link) {
	auto &lane = loops_[k].lanes[{link.peer, link.lane}];
	++loops_[k].stats.links;
	lane.lost_since = 0;
	lane.confirm_until = 0;
	if (lane.link) {
		lane.later.push_back({&link});  // the group link still runs: a replacement (A lane's links)
	} else {
		lane.link = &link;
		++lane.generation;
		reset(lane, loops_[k].stats);
	}
	link.connection->on_read = [this, k, &link] { read(k, link); };
	link.connection->on_drained = [this, k, &link] { drained_out(k, link); };
	// A handshake begun before a rotating reload makes a link that moves at once (Rotation).
	const bool moved = link.rotation < loops_[k].links->rotation();
	DIAG(loops_[k].links->pins().local(), "established k%u id%08x lane%d dialed=%d rot%llu of %llu moved=%d links=%llu later=%zu", k, DIAG_LID(link),
		 int(link.lane), link.dialed, (unsigned long long)link.rotation, (unsigned long long)loops_[k].links->rotation(), moved,
		 (unsigned long long)loops_[k].stats.links.load(), lane.later.size());
	if (link.lane == LinkLane::Bulk)
		open_rpc(k, link, moved);
	if (moved)
		rotate(k, link);
	feed_all(k, lane);
}

inline void HostTransport::rotate_links(std::uint32_t k, std::chrono::milliseconds by) {
	auto &here = loops_[k];
	here.rotate_by = by;
	std::vector<const Link *> moving;
	for (auto &[key, lane] : here.lanes) {
		if (lane.link && lane.link->rotation < here.links->rotation())
			moving.push_back(lane.link);
		for (auto &l : lane.later)
			if (l.link->rotation < here.links->rotation())
				moving.push_back(l.link);
	}
	for (const auto *link : moving)
		rotate(k, *link);
}

inline void HostTransport::rotate(std::uint32_t k, const Link &link) {
	auto &here = loops_[k];
	DIAG(loops_[k].links->pins().local(), "rotate k%u id%08x lane%d draining=%d", k, DIAG_LID(link), int(link.lane), link.connection->draining());
	if (link.connection->draining())
		return;
	if (link.lane == LinkLane::Bulk)
		if (const auto it = here.rpc.find(link.peer); it != here.rpc.end())
			if (auto *t = it->second.table_of(link); t && t->lane) {
				if (t->drain_by)
					return;  // a drain under way keeps its own deadline
				++here.stats.rotated;
				return start_drain(k, link.peer, link, here.rotate_by, true);
			}
	++here.stats.rotated;
	link.connection->close();
}

inline void HostTransport::ended(std::uint32_t k, const Link &link) {
	auto &stats = loops_[k].stats;
	const auto end = link.connection->end();
	stats.dead += end == ConnectionEnd::dead;
	stats.stuck += link.connection->stuck();
	stats.failed += end == ConnectionEnd::failed && !link.connection->stuck();
	auto &lane = loops_[k].lanes[{link.peer, link.lane}];
	bool waiting = false;
	if (auto it = loops_[k].rpc.find(link.peer); link.lane == LinkLane::Bulk && it != loops_[k].rpc.end()) {
		close_table(it->second, link);
		waiting = !it->second.pending.empty() || it->second.holds;  // calls its calls' done made again, or a hold
	}
	if (lane.link != &link) {
		// A later link ended first: the group frames that waited on it go with it (Raft resends).
		std::erase_if(lane.later, [&](const Later &l) { return l.link == &link; });
		if (waiting)
			pump(k, link.peer, link.lane);
		return;
	}
	lane.link = nullptr;
	if (!lane.later.empty()) {
		promote(k, lane);  // a link is up: no node gone, no redial
		return pump(k, link.peer, link.lane);
	}
	reset(lane, loops_[k].stats);
	if (link.lane == LinkLane::Control && !loops_[k].stopping && end == ConnectionEnd::closed) {
		// A graceful close (a rotation's) is no node gone: the redial decides (Node gone).
		lane.confirm_until = loops_[k].at.scheduler.now() + ns(options_.links.connection.dead_after);
		return confirm(k, link.peer);
	}
	if (!lane.active.empty() || waiting)
		pump(k, link.peer, link.lane);
	if (link.lane == LinkLane::Control && !loops_[k].stopping)
		node_gone(link.peer);
}

inline void HostTransport::promote(std::uint32_t k, Lane &lane) {
	auto next = std::move(lane.later.front());
	lane.later.erase(lane.later.begin());
	lane.link = next.link;
	++lane.generation;
	reset(lane, loops_[k].stats);
	for (const auto &frame : next.frames)
		arrived(k, *next.link, frame);
	post_batches(k, *next.link);
}

inline void HostTransport::node_gone(kronuz::consensus::NodeId node) {
	for (std::uint32_t j = 0; j != groups_; ++j)
		on(j, [this, j, node] {
			auto &there = loops_[j];
			if (there.stopping || !there.gone)
				return;
			++there.stats.gone;
			there.gone(node);
		});
}

inline void HostTransport::confirm(std::uint32_t k, kronuz::consensus::NodeId node) {
	auto &here = loops_[k];
	auto &lane = here.lanes[{node, LinkLane::Control}];
	if (here.stopping || lane.link || !lane.confirm_until)
		return;
	const auto now = here.at.scheduler.now();
	if (now >= lane.confirm_until) {
		lane.confirm_until = 0;
		return node_gone(node);
	}
	pump(k, node, LinkLane::Control);
	if (!lane.confirm)
		lane.confirm = std::make_unique<asio::steady_timer>(here.at.executor);
	lane.confirm->expires_after(std::chrono::nanoseconds(std::min(lane.confirm_until - now, ns(options_.redial))));
	lane.confirm->async_wait([this, k, node](asio::error_code error) {
		if (!error)
			confirm(k, node);
	});
}

}  // namespace kronuz::consensus::transport

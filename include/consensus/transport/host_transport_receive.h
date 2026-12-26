// HostTransport's receipt: each frame read, a later link's frames held, the batches posted, and their delivery on the group's loop
#pragma once

#include "host_transport.h"

namespace kronuz::consensus::transport {

inline void HostTransport::arrived(std::uint32_t k, const Link &link, std::string_view frame) {
	auto &here = loops_[k];
	if (frame.size() >= 4 && frame.substr(0, 4) == "DTRP")
		return rpc_arrived(k, link, frame);
	const auto kind = frame.empty() ? 0 : int(static_cast<unsigned char>(frame[0]));
	auto rest = frame.substr(std::min<std::size_t>(frame.size(), 1));
	auto &lane = here.lanes[{link.peer, link.lane}];
	if (lane.link != &link)
		return wait_frame(k, link, lane, frame);
	if (kind == int(FrameKind::closed) && frame.size() == closed_frame) {
		lane.opened.erase(kronuz::journal::get64(rest));
		++here.stats.closed;
		return;
	}
	if (kind == int(FrameKind::credit) && frame.size() == 17) {
		const auto group = kronuz::journal::get64(rest);
		const auto bytes = kronuz::journal::get64(rest);
		if (auto *a = lane.active.find(group)) {
			const auto credited = std::min(bytes, a->outstanding);
			a->outstanding -= credited;
			here.stats.uncredited -= credited;
			if (data_ready(*a))
				push(lane, data_ring, group, *a);
			settle(lane, group, *a);
		}
		return;
	}
	const bool open = kind == int(FrameKind::open) && frame.size() == open_frame;
	if (!open && ((kind != int(FrameKind::control) && kind != int(FrameKind::data)) || frame.size() < frame_header)) {
		++here.stats.malformed;
		link.connection->abort();
		return;
	}
	Received r;
	r.route.group = kronuz::journal::get64(rest);
	r.node = link.peer;
	lane.grouped = true;
	// The receive bound: what the group's frames hold here until its group loop takes them.
	auto &held = lane.arriving[r.route.group];
	if (open || kind == int(FrameKind::control)) {
		if (held.frames >= options_.arriving) {
			++here.stats.flooded;
			release(lane.arriving, r.route.group, 0, 0);
			return;
		}
		++held.frames;
	} else if (held.data && held.data + frame.size() > options_.window) {
		++here.stats.overrun;  // past the credit the sender was given
		link.connection->abort();
		return;
	} else {
		held.data += frame.size();
	}
	if (open) {
		r.payload.assign(frame);
		here.in[loop_of_group(r.route.group)].frames.emplace_back(std::move(r), true);
		return;
	}
	r.route.source = kronuz::journal::get64(rest);
	r.route.destination = kronuz::journal::get64(rest);
	r.data = kind == int(FrameKind::data);
	r.payload.assign(rest);
	++here.stats.received;
	here.in[loop_of_group(r.route.group)].frames.emplace_back(std::move(r), false);
}

inline void HostTransport::wait_frame(std::uint32_t k, const Link &link, Lane &lane, std::string_view frame) {
	auto &here = loops_[k];
	const auto it = std::find_if(lane.later.begin(), lane.later.end(), [&](const Later &l) { return l.link == &link; });
	if (it == lane.later.end()) {
		++here.stats.refused;
		return;
	}
	const auto kind = frame.empty() ? 0 : int(static_cast<unsigned char>(frame[0]));
	if (kind < int(FrameKind::control) || kind > int(FrameKind::closed) || frame.size() < 9) {
		++here.stats.malformed;
		link.connection->abort();
		return;
	}
	auto rest = frame.substr(1);
	const auto group = kronuz::journal::get64(rest);
	auto &held = it->held[group];
	if (kind != int(FrameKind::data)) {
		if (held.frames >= options_.arriving) {
			++here.stats.flooded;
			release(it->held, group, 0, 0);
			return;
		}
		++held.frames;
	} else if (held.data && held.data + frame.size() > options_.window) {
		++here.stats.overrun;
		link.connection->abort();
		return;
	} else {
		held.data += frame.size();
	}
	it->frames.emplace_back(frame);
}

inline void HostTransport::read(std::uint32_t k, const Link &link) {
	auto &lane = loops_[k].lanes[{link.peer, link.lane}];
	if (lane.link != &link)
		return;
	post_batches(k, link);
	feed(k, lane);  // credit that arrived in this read
}

inline void HostTransport::post_batches(std::uint32_t k, const Link &link) {
	auto &here = loops_[k];
	const auto generation = here.lanes[{link.peer, link.lane}].generation;
	bool any = false;
	for (std::uint32_t to = 0; to != loops_.size(); ++to) {
		auto &batch = here.in[to];
		if (batch.frames.empty())
			continue;
		if (!any)
			++here.stats.reads;  // before its posts, so a reader loading posts first sees at most L - 1 a read
		any = true;
		batch.from = k;
		batch.peer = {link.peer, link.lane, generation};
		batch.limits = link.remote.limits;
		auto moved = std::move(batch);
		batch = Batch{};
		if (to == k) {
			deliver(k, std::move(moved));
		} else {
			++here.stats.posts;
			on(to, [this, to, moved = std::move(moved)]() mutable { deliver(to, std::move(moved)); });
		}
	}
}

inline void HostTransport::deliver(std::uint32_t k, Batch batch) {
	auto &here = loops_[k];
	auto &connection = here.opened[{batch.peer.node, batch.peer.lane}];
	if (batch.peer.generation > connection.generation) {
		connection.generation = batch.peer.generation;
		connection.groups.clear();
	}
	const bool current = batch.peer.generation == connection.generation;
	std::vector<Owed> owed;  // a run of one group's frames shares a record
	auto owe_for = [&](GroupId group) -> Owed & {
		if (owed.empty())
			owed.reserve(batch.frames.size());
		if (owed.empty() || owed.back().group != group)
			owed.push_back({group});
		return owed.back();
	};
	for (auto &[r, open] : batch.frames) {
		const auto *stored = here.stored.find(r.route.group);
		if (open) {
			auto &o = owe_for(r.route.group);
			++o.frames;
			if (!opening(here, stored, current, connection, r.route.group, r.payload))
				o.close = true;
			continue;
		}
		bool taken = false;
		try {
			auto *opened = stored && current ? connection.groups.find(r.route.group) : nullptr;
			switch (admit(r.route, r.node, stored ? stored->incarnation : 0, opened != nullptr, options_.member_of)) {
			case Admission::admitted:
				report(here, *opened, r.route, batch.limits);
				taken = here.deliver && here.deliver(r);
				here.stats.refused += !taken;
				break;
			case Admission::unstored:
				++here.stats.unstored;
				owe_for(r.route.group).close = true;
				break;
			case Admission::unopened:
				++here.stats.unopened;
				owe_for(r.route.group).close = true;
				break;
			case Admission::misrouted:
				++here.stats.misrouted;
				break;
			case Admission::spoofed:
				++here.stats.spoofed;
				break;
			}
		} catch (...) {
			++here.stats.refused;
		}
		if (r.data)
			owe_for(r.route.group).bytes += frame_header + r.payload.size();
		else
			++owe_for(r.route.group).frames;
	}
	if (owed.empty())
		return;
	auto grant = [this, from = batch.from, peer = batch.peer, owed = std::move(owed)]() mutable {
		auto &lane = loops_[from].lanes[{peer.node, peer.lane}];
		if (lane.generation != peer.generation || !lane.link)
			return;  // the connection the frames came on ended; its credit went with it
		for (const auto &o : owed)
			release(lane.arriving, o.group, o.bytes, o.frames);  // the group loop took them: the receive bound releases them
		owe(lane, std::move(owed), loops_[from].stats);
		feed(from, lane);
	};
	if (batch.from == k)
		grant();
	else
		on(batch.from, std::move(grant));
}

inline void HostTransport::report(Loop &here, kronuz::consensus::NodeId &last, const Route &route, const kronuz::consensus::Limits &limits) {
	if (last == route.source || !here.report)
		return;
	last = route.source;
	here.report(route.group, {route.source, limits});
}

inline bool HostTransport::opening(Loop &here, const Stored *stored, bool current, Opened &connection, GroupId group, std::string_view frame) {
	const auto open = decode_open(frame);
	if (!stored) {
		++here.stats.unstored;
		return false;
	}
	if (!current) {
		++here.stats.mismatched;
		return false;  // a stale connection's open changes nothing on the current one
	}
	if (!open || open_fault(options_.open_of(group), open->second)) {
		connection.groups.erase(group);
		++here.stats.mismatched;
		return false;
	}
	(void)connection.groups[group];  // an open again keeps the source already reported
	++here.stats.opens;
	return true;
}

}  // namespace kronuz::consensus::transport

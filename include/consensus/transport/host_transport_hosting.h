// HostTransport's hosting: construction, the loops, the groups it stores, the nodes it admits and removes, a reload and its boot
#pragma once

#include "host_transport.h"

namespace kronuz::consensus::transport {

inline HostTransport::HostTransport(std::vector<HostLoop> loops, std::vector<HostLoop> bulk, std::shared_ptr<asio::ssl::context> tls,
			  const NodePins &pins, kronuz::consensus::Identity cluster,
			  const std::map<kronuz::consensus::NodeId, PeerAddress> &addresses, HostTransportOptions options)
	: options_(std::move(options)), serving_(options_.rpc.serving_bytes), calling_(options_.rpc.calling_bytes),
	  outgoing_(options_.rpc.outgoing_bytes), groups_(std::uint32_t(loops.size())), bulk_(std::uint32_t(bulk.size())),
	  loops_(loops.size() + bulk.size()) {
	if (loops.empty() || loops.size() > 4096 || bulk.empty() || bulk.size() > 4096)
		throw std::invalid_argument("host transport: 1 to 4,096 loops and 1 to 4,096 bulk loops");
	loops.insert(loops.end(), bulk.begin(), bulk.end());
	if (!options_.member_of || !options_.open_of)
		throw std::invalid_argument("host transport: member_of and open_of are required");
	kronuz::consensus::validate_limits(options_.links.limits);
	if (options_.links.connection.maximum_frame < frame_header + control_frame_bound(options_.links.limits))
		throw std::invalid_argument("host transport: maximum_frame below a frame of this node's rpc_bytes");
	if (options_.links.rpc_max && options_.links.connection.maximum_frame < rpc::frame_bytes)
		throw std::invalid_argument("host transport: maximum_frame below the RPC lane's largest frame");
	if (options_.rpc.outgoing_bytes < rpc::frame_bytes)
		throw std::invalid_argument("host transport: rpc_outgoing_bytes below the RPC lane's largest frame");
	for (std::uint32_t k = 0; k != loops_.size(); ++k) {
		auto &loop = loops_[k];
		loop.at = loops[k];
		loop.out.resize(loops_.size());
		loop.in.resize(loops_.size());
		loop.links = std::make_unique<Links>(loop.at.executor, loop.at.scheduler, tls, pins, cluster, addresses, options_.links);
		loop.links->owner = [this](kronuz::consensus::NodeId node, LinkLane lane) { return loops_[loop_of(node, lane)].links.get(); };
		loop.links->on_established = [this, k](const Link &link) { established(k, link); };
		loop.links->on_ended = [this, k](const Link &link) { ended(k, link); };
		loop.links->on_frame = [this, k](const Link &link, std::string_view frame) { arrived(k, link, frame); };
	}
	if (options_.join) {
		joins_ = std::make_shared<JoinService>(tls, cluster, options_.join, options_.joins);
		for (auto &loop : loops_)
			loop.links->joins = joins_;
	}
	if (options_.rpc.reader)
		serves_[fetch_method] = [this](RpcCall c, const rpc::Incoming &in) { return serve_fetch(c, in); };
}

inline std::uint32_t HostTransport::loop_of_group(GroupId group) const noexcept {
	return kronuz::journal::host_detail::loop(kronuz::journal::host_detail::slot(group), groups_);
}

inline std::uint32_t HostTransport::loop_of_node(kronuz::consensus::NodeId node) const noexcept {
	return kronuz::journal::host_detail::loop(kronuz::journal::host_detail::slot(node), groups_);
}

inline std::uint32_t HostTransport::bulk_loop_of_node(kronuz::consensus::NodeId node) const noexcept {
	return groups_ + kronuz::journal::host_detail::loop(kronuz::journal::host_detail::slot(node), bulk_);
}

inline std::uint32_t HostTransport::loop_of(kronuz::consensus::NodeId node, LinkLane lane) const noexcept {
	return lane == LinkLane::Bulk ? bulk_loop_of_node(node) : loop_of_node(node);
}

inline void HostTransport::store(GroupId group, kronuz::consensus::NodeId incarnation) {
	if (!incarnation)
		throw std::invalid_argument("host transport: incarnation 0");
	using kronuz::consensus::Identity;
	if (const auto open = options_.open_of(group); open.cluster == Identity{} || open.group == Identity{} || open.epoch == Identity{})
		throw std::invalid_argument("host transport: a zero identity in a group's open");
	auto &here = loops_[loop_of_group(group)];
	here.stored[group] = {incarnation, ++here.serial};
	unopen(here, group);
}

inline void HostTransport::forget(GroupId group) {
	auto &here = loops_[loop_of_group(group)];
	here.stored.erase(group);
	unopen(here, group);
}

inline void HostTransport::admit_node(kronuz::consensus::NodeId node, PeerAddress address, std::optional<Fingerprint> pin) {
	auto &links = *loops_[loop_of_node(node)].links;
	links.pins().admit(node, pin);
	links.route(node, address);
	on(bulk_loop_of_node(node), [this, node, address = std::move(address)]() mutable {
		loops_[bulk_loop_of_node(node)].links->route(node, std::move(address));
	});
}

inline void HostTransport::remove_node(kronuz::consensus::NodeId node) {
	loops_[loop_of_node(node)].links->remove(node);
	on(bulk_loop_of_node(node), [this, node] {
		auto &there = loops_[bulk_loop_of_node(node)];
		there.links->unroute(node);
		if (auto it = there.lanes.find({node, LinkLane::Bulk}); it != there.lanes.end()) {
			drop(there, it->second);
			it->second.later.clear();  // aborted with the rest: none becomes the group link
		}
		if (auto it = there.rpc.find(node); it != there.rpc.end()) {
			close_tables(it->second);  // now, so a call posted before the aborted links end dials anew
			fail(it->second, rpc::Outcome::not_connected);
		}
	});
}

inline void HostTransport::reload(std::shared_ptr<asio::ssl::context> tls, Reload how) {
	if (!tls)
		throw std::invalid_argument("host transport: reload without a context");
	cache_certificates(*tls);  // before any loop handshakes with it
	loops_[0].links->pins().reload(tls->native_handle());
	if (joins_)
		joins_->reload(tls);
	auto left = std::make_shared<std::atomic<std::size_t>>(loops_.size());
	auto applied = std::make_shared<std::function<void()>>(std::move(how.applied));
	for (std::uint32_t k = 0; k != loops_.size(); ++k)
		on(k, [this, k, tls, rotate = how.rotate, by = how.drain_by, left, applied] {
			loops_[k].links->reload(tls, rotate);
			if (rotate)
				rotate_links(k, by);
			if (left->fetch_sub(1, std::memory_order_acq_rel) == 1 && *applied)
				on(0, [applied] { (*applied)(); });
		});
}

inline void HostTransport::boot(kronuz::consensus::Identity id, std::uint64_t directory) {
	for (auto &loop : loops_)
		asio::post(loop.at.executor, [links = loop.links.get(), id, directory] { links->boot(id, directory); });
}

template <class F>
inline void HostTransport::on(std::uint32_t loop, F f) {
	asio::post(loops_[loop].at.executor, std::move(f));
}

inline void HostTransport::unopen(Loop &here, GroupId group) {
	for (auto &[peer, opened] : here.opened)
		opened.groups.erase(group);
}

}  // namespace kronuz::consensus::transport

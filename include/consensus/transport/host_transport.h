#pragma once
#include "codec.h"
#include "fetch.h"
#include "hello.h"
#include "links.h"
#include "rpc.h"
#include <algorithm>
#include <asio/post.hpp>
#include <asio/steady_timer.hpp>
#include <atomic>
#include <deque>
#include <functional>
#include <journal/host.h>
#include <optional>

// The host transport (docs/mechanisms/host-transport.md): a Control and a Bulk connection per
// peer node, shared by every group of the two nodes: Control on the group loop its node places
// on, Bulk on the bulk loop it places on, which carries no group. A
// frame names its group and incarnations; the reader batches frames by the group's loop and
// posts each batch once per read. Senders keep per-group queues and ready rings: control frames
// first, round robin across ready groups, and data frames within each group's credit; a feed
// does O(1) work per frame. A group's frames are admitted per frame (R7) once the peer's group
// open matched on that connection. The RPC lane rides Bulk beside them (docs/mechanisms/rpc-lane.md).
namespace kronuz::consensus::transport {
using GroupId = std::uint64_t;

// What a frame carries: a control or a data message for a group, credit back for data, a
// group's open, or the receiver's refusal of the group on this connection (open it again).
enum class FrameKind : std::uint8_t { control = 1, data = 2, credit = 3, open = 4, closed = 5 };
// The group and the incarnations a message goes from and to.
struct Route {
	GroupId group = 0;
	kronuz::consensus::NodeId source = 0, destination = 0;
};
constexpr std::size_t frame_header = 25;  // kind, then group, source and destination (credit: group, bytes)
constexpr std::size_t open_frame = 89;    // kind, group, then cluster, group identity, epoch and profile
constexpr std::size_t closed_frame = 9;   // kind, group
// The largest data frame a node of `limits` sends: the header and an append of rpc_bytes. The
// window and the data queue count frames whole, header included.
inline std::uint64_t data_frame_bound(const kronuz::consensus::Limits &limits = {}) {
	return frame_header + control_frame_bound(limits);
}

// What every member of a group agrees on, checked per connection by the group-open exchange
// (async-drivers Q7 (a)): what Peers' per-group hello checks. None of it is membership.
struct GroupOpen {
	kronuz::consensus::Identity cluster{}, group{}, epoch{};
	Fingerprint profile{};
};
// Which field of a peer's open differs from this host's, or null when none does.
inline const char *open_fault(const GroupOpen &local, const GroupOpen &remote) noexcept {
	if (remote.cluster != local.cluster)
		return "cluster";
	if (remote.group != local.group)
		return "group";
	if (remote.epoch != local.epoch)
		return "epoch";
	if (remote.profile != local.profile)
		return "profile";
	return nullptr;
}
inline std::string encode_open(GroupId group, const GroupOpen &open) {
	std::string frame(1, char(FrameKind::open));
	kronuz::journal::put64(frame, group);
	for (auto *id : {&open.cluster, &open.group, &open.epoch})
		frame.append(id->data(), id->size());
	frame.append(reinterpret_cast<const char *>(open.profile.data()), open.profile.size());
	return frame;
}
// An open frame's group and fields; nullopt when it is not one.
inline std::optional<std::pair<GroupId, GroupOpen>> decode_open(std::string_view frame) {
	if (frame.size() != open_frame || frame[0] != char(FrameKind::open))
		return std::nullopt;
	frame.remove_prefix(1);
	std::pair<GroupId, GroupOpen> r;
	r.first = kronuz::journal::get64(frame);
	for (auto *id : {&r.second.cluster, &r.second.group, &r.second.epoch}) {
		std::copy_n(frame.begin(), id->size(), id->begin());
		frame.remove_prefix(id->size());
	}
	std::copy_n(frame.begin(), r.second.profile.size(), r.second.profile.begin());
	return r;
}

// Why a message frame is refused, per R7 (docs/mechanisms/host-transport.md, Identity).
enum class Admission : std::uint8_t { admitted, unstored, unopened, misrouted, spoofed };
// `held` is the group's incarnation on this host (0: not stored), `opened` whether the
// connection's open matched, `node` the connection's authenticated node, and `member_of` the
// member the receiver's membership names for an incarnation. An incarnation it does not name (a
// joiner's leader, a leader a follower lags) is admitted: Core decides by term, incarnation and log.
template <class MemberOf>
Admission admit(const Route &route, kronuz::consensus::NodeId node, kronuz::consensus::NodeId held, bool opened,
				MemberOf &&member_of) {
	if (!held)
		return Admission::unstored;
	if (!opened)
		return Admission::unopened;
	if (route.destination != held)
		return Admission::misrouted;
	if (auto source = member_of(route.group, route.source); source && source->node != node)
		return Admission::spoofed;
	return Admission::admitted;
}
// The member the group's membership names for an incarnation, or nullopt where it names none.
// Called on the group's loop, so loops call it at once for different groups.
using MemberOf = std::function<std::optional<kronuz::consensus::Member>(GroupId, kronuz::consensus::NodeId)>;
// The open of a group the host stores, as its latest store() made it: the host keeps it, so an idle
// group costs the transport no copy. Called on the group's loop, as MemberOf is.
using OpenOf = std::function<GroupOpen(GroupId)>;

// A message frame as the group's loop receives it; `node` is the connection's authenticated node.
struct Received {
	Route route;
	kronuz::consensus::NodeId node = 0;
	bool data = false;
	std::string payload;
};

// The one per-group table of the transport (docs/mechanisms/host-transport.md, Tables): entries
// dense in a vector, found through an open-addressed index of their slots (linear probing,
// load 0.5-0.75, backward-shift deletion). An erase moves the last entry into the hole.
template <class V> class GroupTable {
  public:
	struct Entry {
		GroupId id;
		V value;
	};
	V *find(GroupId id) noexcept {
		const auto i = position(id);
		return i == npos ? nullptr : &entries_[index_[i] - 1].value;
	}
	const V *find(GroupId id) const noexcept { return const_cast<GroupTable *>(this)->find(id); }
	bool contains(GroupId id) const noexcept { return position(id) != npos; }
	// The entry, a value-initialized one when absent; an insert may move every entry.
	V &operator[](GroupId id) {
		if (auto *v = find(id))
			return *v;
		if ((entries_.size() + 1) * 4 > index_.size() * 3)
			rehash((entries_.size() + 1) * 2);
		if (entries_.size() == entries_.capacity())
			entries_.reserve(entries_.size() + entries_.size() / 2 + 4);
		entries_.push_back({id, V{}});
		place(id, std::uint32_t(entries_.size()));
		return entries_.back().value;
	}
	bool erase(GroupId id) {
		auto hole = position(id);
		if (hole == npos)
			return false;
		const std::size_t slot = index_[hole] - 1, n = index_.size();
		for (auto j = next(hole); index_[j]; j = next(j))
			if ((j + n - home(entries_[index_[j] - 1].id)) % n >= (j + n - hole) % n) {
				index_[hole] = index_[j];
				hole = j;
			}
		index_[hole] = 0;
		if (const auto last = entries_.size() - 1; slot != last) {
			entries_[slot] = std::move(entries_[last]);
			index_[position(entries_[slot].id)] = std::uint32_t(slot + 1);
		}
		entries_.pop_back();
		if (entries_.empty()) {
			clear();
		} else if (index_.size() > 16 && entries_.size() * 8 < index_.size()) {
			entries_.shrink_to_fit();
			rehash(entries_.size() * 2);
		}
		return true;
	}
	void clear() noexcept {
		std::vector<Entry>().swap(entries_);
		std::vector<std::uint32_t>().swap(index_);
	}
	std::size_t size() const noexcept { return entries_.size(); }
	bool empty() const noexcept { return entries_.empty(); }
	auto begin() noexcept { return entries_.begin(); }
	auto end() noexcept { return entries_.end(); }

  private:
	static constexpr std::size_t npos = ~std::size_t{0};
	// splitmix64's finalizer, then (h * n) >> 64: an index position without a division.
	std::size_t home(GroupId id) const noexcept {
		id = (id ^ (id >> 30)) * 0xbf58476d1ce4e5b9ull;
		id = (id ^ (id >> 27)) * 0x94d049bb133111ebull;
		id ^= id >> 31;
		return std::size_t((static_cast<unsigned __int128>(id) * index_.size()) >> 64);
	}
	std::size_t next(std::size_t i) const noexcept { return i + 1 == index_.size() ? 0 : i + 1; }
	std::size_t position(GroupId id) const noexcept {
		if (index_.empty())
			return npos;
		for (auto i = home(id);; i = next(i)) {
			if (!index_[i])
				return npos;
			if (entries_[index_[i] - 1].id == id)
				return i;
		}
	}
	void place(GroupId id, std::uint32_t slot) noexcept {
		auto i = home(id);
		while (index_[i])
			i = next(i);
		index_[i] = slot;
	}
	void rehash(std::size_t n) {
		index_.assign(std::max<std::size_t>(n, 8), 0);
		for (std::size_t s = 0; s != entries_.size(); ++s)
			place(entries_[s].id, std::uint32_t(s + 1));
	}
	std::vector<Entry> entries_;
	std::vector<std::uint32_t> index_;  // an entry's slot + 1; 0 is empty
};

// What a host owes a peer on one connection for the groups it receives from it: credit, and a
// closed where the peer's frames were refused here, as records in the order the batches came.
// While the connection cannot send, the records merge per group each time they double (at 4,096
// at least), so they stay O(groups); a repaid prefix past half of them is freed; and at most
// `closes` closed answers are owed at once: past that a refusal goes unanswered, and the peer's
// next frame for the group is refused, and answered, again.
class Owing {
  public:
	struct Record {
		GroupId group = 0;
		std::uint64_t bytes = 0;
		bool close = false;
		std::uint32_t frames = 0;  // control and open frames its group loop took: the receive bound's, not owed
	};
	static constexpr std::size_t floor = 4096;
	// A batch's records join, at most `closes` of them owing a closed; returns the closed answers dropped.
	std::size_t add(std::vector<Record> batch, std::size_t closes) {
		std::size_t n = 0, dropped = 0;
		for (auto &r : batch) {
			if (r.close && closes_ < closes) {
				++closes_;
			} else if (r.close) {
				r.close = false;
				++dropped;
			}
			if (r.bytes || r.close)
				batch[n++] = r;
		}
		batch.resize(n);
		if (empty()) {
			records_ = std::move(batch);
			repaid_ = 0;
			return dropped;
		}
		if (repaid_ * 2 >= records_.size())
			drop_repaid();
		records_.insert(records_.end(), batch.begin(), batch.end());
		if (owed() >= merge_at_)
			merge();
		return dropped;
	}
	bool empty() const noexcept { return repaid_ == records_.size(); }
	std::size_t owed() const noexcept { return records_.size() - repaid_; }
	std::size_t held() const noexcept { return records_.size(); }  // repaid ones included
	std::size_t closes() const noexcept { return closes_; }
	// The next record owed; the records go once all are repaid.
	Record next() {
		const auto r = records_[repaid_++];
		closes_ -= r.close;
		if (empty())
			clear();
		return r;
	}
	void clear() {
		std::vector<Record>().swap(records_);
		repaid_ = closes_ = 0;
		merge_at_ = floor;
	}

  private:
	void drop_repaid() {
		records_.erase(records_.begin(), records_.begin() + std::ptrdiff_t(repaid_));
		repaid_ = 0;
	}
	void merge() {
		drop_repaid();
		auto &v = records_;
		std::stable_sort(v.begin(), v.end(), [](const Record &a, const Record &b) { return a.group < b.group; });
		std::size_t m = 0;
		for (std::size_t i = 0; i != v.size(); ++i) {
			if (m && v[m - 1].group == v[i].group) {
				closes_ -= v[m - 1].close && v[i].close;
				v[m - 1].bytes += v[i].bytes;
				v[m - 1].close |= v[i].close;
			} else {
				v[m++] = v[i];
			}
		}
		v.resize(m);
		merge_at_ = std::max(floor, 2 * m);
	}
	std::vector<Record> records_;
	std::size_t repaid_ = 0, merge_at_ = floor, closes_ = 0;
};

// The RPC lane's host-wide pools (D5) and each connection's call table.
struct RpcOptions {
	std::size_t serving_bytes = std::size_t{256} << 20;  // served requests' bodies
	std::size_t calling_bytes = std::size_t{256} << 20;  // this host's calls' responses
	std::size_t outgoing_bytes = std::size_t{64} << 20;  // lane frames queued to send; at least rpc::frame_bytes
	rpc::LaneOptions lane;
	// D7: a Bulk connection that carries no group, no hold and no call drains after `idle`; a
	// drain's calls get `drain_deadline` to end before the connection aborts.
	std::chrono::milliseconds idle{60'000}, drain_deadline{5'000};
	// D8: fetch is method 1. `reader` serves this host's names (none: unknown_method) on the bulk
	// loop of the asking node, so a slow read holds that loop's Bulk, never a group; at most
	// `fetches` of this host's fetches await each peer; a reply holds at most `fetch_bytes` and
	// arrives within `fetch_deadline`.
	FetchReader reader;
	std::size_t fetches = 4, fetch_bytes = std::size_t{64} << 20;
	std::chrono::milliseconds fetch_deadline{30'000};
};
// Fetch on the lane: method 1, and the Error code a server sends for a name it holds none of.
inline constexpr rpc::MethodId fetch_method = 1;
inline constexpr rpc::Code fetch_missing = rpc::Code(256);
// A call on the lane, on its connection's loop (bulk_loop_of_node(node)): one this host made or serves.
struct RpcCall {
	kronuz::consensus::NodeId node = 0;
	std::uint64_t id = 0;
};
// The lane's counters of one loop, readable from any thread; no group's counter moves for it.
struct LaneStats {
	std::atomic<std::uint64_t> calls{0}, served{0}, frames_in{0}, frames_out{0}, bytes_in{0}, bytes_out{0};
	std::atomic<std::uint64_t> drains{0}, retired{0};  // Drains this end sent; connections it then closed gracefully
	std::atomic<std::uint64_t> fetches_asked_again{0};  // fetches whose connection ended under them, asked on the next
	std::atomic<std::uint64_t> requeued{0};  // calls a drain handed back unprocessed, placed again (rpc-lane.md, D7)
	std::atomic<std::uint64_t> outcomes[rpc::outcomes] = {};  // calls ended here, by rpc::Outcome
	std::uint64_t ended(rpc::Outcome o) const noexcept { return outcomes[std::size_t(o)]; }
};

struct HostTransportOptions {
	LinkOptions links;
	RpcOptions rpc;
	// The issuer hook for joins on this host's port (docs/mechanisms/admission.md, Joining), and
	// their pool; without a hook the port takes nodes only.
	JoinHook join;
	JoinOptions joins;
	// Data frames' bytes, headers included: what a group may have sent and not yet credited per
	// connection (two of the largest frames), and what it queues there (four; more are dropped).
	std::uint64_t window = 2 * data_frame_bound(), data_queue = 4 * data_frame_bound();
	std::size_t control_queue = 64;     // control frames a group queues per connection; more are dropped
	std::size_t feed = 64 * 1024;       // bytes handed to a connection once its queue is out
	std::chrono::milliseconds redial{200};
	MemberOf member_of;  // required: the per-frame rule's source check
	OpenOf open_of;      // required: a stored group's open, sent and checked by the group-open exchange
	// Closed answers a connection owes at once; past it a refusal goes unanswered, and the peer's
	// next frame for that group is refused, and answered, again (transport-identity N1).
	std::size_t closes = 4096;
	// What a connection's frames for one group may hold on this host before its group loop takes
	// them: data within `window` (one frame past it when none is held), as the sender's credit
	// allows, else the connection ends (`overrun`); and `arriving` control and open frames, else
	// the frame is refused (`flooded`).
	std::size_t arriving = 256;
};

// Counters of one loop, readable from any thread.
struct HostTransportStats {
	std::atomic<std::uint64_t> links{0}, sent{0}, received{0}, reads{0}, posts{0}, dropped{0}, refused{0}, malformed{0};
	// The group-open exchange and the per-frame rule: opens matched and not, the receiver's
	// refusals that came back (closed), and message frames refused by each Admission.
	std::atomic<std::uint64_t> opens{0}, mismatched{0}, closed{0}, unstored{0}, unopened{0}, misrouted{0}, spoofed{0};
	// Groups a feed examined to choose its frames: one per frame, whatever the group count.
	std::atomic<std::uint64_t> visited{0};
	// A level, not a count: data bytes this loop's connections sent that their peers have not
	// credited yet. Zero once every group's credit is back.
	std::atomic<std::uint64_t> uncredited{0};
	// A level: records this loop's connections hold of what they owe their peers (credit, closed),
	// repaid ones included until they are freed; and closed answers dropped past `closes`.
	std::atomic<std::uint64_t> owed{0}, unanswered{0};
	// Peer nodes reported gone on this loop: one per Control connection that failed or died, and
	// one per graceful close (close_notify) with no Control link up again within dead_after.
	std::atomic<std::uint64_t> gone{0};
	// The receive bound: connections ended for data past a group's window, control frames refused.
	std::atomic<std::uint64_t> overrun{0}, flooded{0};
	// Links ended by a dead_after rule: the peer sent nothing (dead), or a write waited with no
	// drain (stuck); and by any other failure (a socket, TLS or framing error, or an abort).
	std::atomic<std::uint64_t> dead{0}, stuck{0}, failed{0};
	// Rotating reloads (rpc-lane.md, Rotation): links this loop moved off an older context, and
	// calls on them still started at the rotation's drain_by, which ended connection_aborted.
	std::atomic<std::uint64_t> rotated{0}, rotate_aborted{0};
};

// How HostTransport::reload takes a new context. `rotate` moves every link made under an older one
// with no call aborted before `drain_by`: Bulk drains its lane, then closes gracefully, and
// Control closes gracefully; each dials again on demand. `applied` runs on loop 0 once every
// loop ran the reload.
struct Reload {
	bool rotate = false;
	std::chrono::milliseconds drain_by{5'000};
	std::function<void()> applied;
};

// A loop of the host: where its tasks run and its sockets wait.
struct HostLoop {
	asio::any_io_executor executor;
	task::scheduler_ref scheduler;
};

// Destroy it after stop(), once drained() on every loop, bulk loops included, and the loops have
// stopped running.
class HostTransport {
  public:
	// On the group's loop, for each received message the per-frame rule admitted: false when the
	// group cannot take it now, and the frame is dropped and counted (Raft resends). Its credit
	// returns either way.
	using Deliver = std::function<bool(const Received &)>;
	// On the group's loop: the node limits its peer's hello reported for a source incarnation, once
	// per incarnation and connection, before that source's first admitted frame on it (Core's
	// PeerLimits, which caps what the group's leader sends that member).
	using ReportLimits = std::function<void(GroupId, const kronuz::consensus::PeerLimits &)>;
	// On each group loop: a peer node whose Control connection failed or died, or closed gracefully
	// and was not up again within dead_after, so this host no longer hears it. One detector per
	// node pair, in place of each group's heartbeats (quiescence's LeaderGone).
	using NodeGone = std::function<void(kronuz::consensus::NodeId)>;

	// A served call: its events, or none to answer unknown_method. The handler acts on the call
	// from its events, which run on the call's loop; `call` names it to write, consume and stop.
	using Serve = std::function<std::optional<rpc::Events>(RpcCall call, const rpc::Incoming &)>;

	// `loops` run the groups and the peers' Control connections; `bulk` the peers' Bulk connections,
	// their calls and the fetch reader, and no group. Loop indexes are 0..L-1 for `loops`, then
	// L..L+B-1 for `bulk`.
	HostTransport(std::vector<HostLoop> loops, std::vector<HostLoop> bulk, std::shared_ptr<asio::ssl::context> tls,
				  const NodePins &pins, kronuz::consensus::Identity cluster,
				  const std::map<kronuz::consensus::NodeId, PeerAddress> &addresses, HostTransportOptions options = {})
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
	HostTransport(const HostTransport &) = delete;
	HostTransport &operator=(const HostTransport &) = delete;

	// The group loops, what groups place by; bulk loops follow them.
	std::uint32_t loops() const noexcept { return groups_; }
	std::uint32_t bulk_loops() const noexcept { return bulk_; }
	std::uint32_t loop_of_group(GroupId group) const noexcept {
		return kronuz::journal::host_detail::loop(kronuz::journal::host_detail::slot(group), groups_);
	}
	// The group loop of `node`'s Control connection.
	std::uint32_t loop_of_node(kronuz::consensus::NodeId node) const noexcept {
		return kronuz::journal::host_detail::loop(kronuz::journal::host_detail::slot(node), groups_);
	}
	// The bulk loop of `node`'s Bulk connection, its calls and the fetches it serves.
	std::uint32_t bulk_loop_of_node(kronuz::consensus::NodeId node) const noexcept {
		return groups_ + kronuz::journal::host_detail::loop(kronuz::journal::host_detail::slot(node), bulk_);
	}
	std::uint32_t loop_of(kronuz::consensus::NodeId node, LinkLane lane) const noexcept {
		return lane == LinkLane::Bulk ? bulk_loop_of_node(node) : loop_of_node(node);
	}
	const HostTransportStats &stats(std::uint32_t loop) const { return loops_.at(loop).stats; }
	const LaneStats &lane_stats(std::uint32_t loop) const { return loops_.at(loop).lane_stats; }
	const rpc::ByteBudget &serving_pool() const noexcept { return serving_; }
	const rpc::ByteBudget &calling_pool() const noexcept { return calling_; }
	const rpc::ByteBudget &outgoing_pool() const noexcept { return outgoing_; }
	// Before any frame arrives: what loop `loop` delivers.
	void on_deliver(std::uint32_t loop, Deliver deliver) { loops_.at(loop).deliver = std::move(deliver); }
	// Before any frame arrives: where loop `loop` reports its peers' limits.
	void on_peer_limits(std::uint32_t loop, ReportLimits report) { loops_.at(loop).report = std::move(report); }
	// Before start(): where loop `loop` hears that a peer node is gone.
	void on_node_gone(std::uint32_t loop, NodeGone gone) { loops_.at(loop).gone = std::move(gone); }
	// On `loop`: its connections' counters, hellos refused by version among them.
	const LinkStats &link_stats(std::uint32_t loop) const { return loops_.at(loop).links->stats(); }
	// On the group's loop: the host stores `group` as its incarnation `incarnation`, with the open
	// `open_of(group)` gives now. A peer's frames for it are admitted on a connection once that
	// peer's open matches it; storing again (after the open changes, say) replaces both and opens
	// the group again on every connection. A zero cluster, group or epoch is refused, as a hello
	// refused it.
	void store(GroupId group, kronuz::consensus::NodeId incarnation) {
		if (!incarnation)
			throw std::invalid_argument("host transport: incarnation 0");
		using kronuz::consensus::Identity;
		if (const auto open = options_.open_of(group); open.cluster == Identity{} || open.group == Identity{} || open.epoch == Identity{})
			throw std::invalid_argument("host transport: a zero identity in a group's open");
		auto &here = loops_[loop_of_group(group)];
		here.stored[group] = {incarnation, ++here.serial};
		unopen(here, group);
	}
	// On the group's loop: the host no longer stores `group`; its frames are refused, and it
	// queues none (frames already queued on a connection still go).
	void forget(GroupId group) {
		auto &here = loops_[loop_of_group(group)];
		here.stored.erase(group);
		unopen(here, group);
	}

	// On loop_of_node(node): admits `node` at `address`, pinned to `pin` or, with none, to the
	// certificate the trust policy accepts at its first join (NodePins::admit); its dials go to
	// `address` from now on, its Bulk dials once the route posted to its bulk loop runs there (before
	// anything posted there after this returns). Admitting it again moves its address.
	void admit_node(kronuz::consensus::NodeId node, PeerAddress address, std::optional<Fingerprint> pin = std::nullopt) {
		auto &links = *loops_[loop_of_node(node)].links;
		links.pins().admit(node, pin);
		links.route(node, address);
		on(bulk_loop_of_node(node), [this, node, address = std::move(address)]() mutable {
			loops_[bulk_loop_of_node(node)].links->route(node, std::move(address));
		});
	}
	// On loop_of_node(node): removes `node` (Links::remove): its certificates are refused and its
	// Control connection aborts; then on its bulk loop, posted, its Bulk connection aborts and its
	// calls end, not_connected or connection_aborted. It is not dialed until admitted again.
	void remove_node(kronuz::consensus::NodeId node) {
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

	// From any thread: `tls`, a context with this node's renewed certificate (the same key) or a
	// new CA bundle, replaces the host's. New connections use it, every check verifies against
	// its CAs, and each loop then aborts the links whose peer's chain no longer verifies, and
	// with `how.rotate` moves the others (Reload). Throws std::invalid_argument when its
	// certificate is not this node's key.
	void reload(std::shared_ptr<asio::ssl::context> tls, Reload how = {}) {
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
	// From any thread: the boot this host's hellos carry, and the directory version that admitted
	// it (0 before admission, M7), on every loop from its next connection on.
	void boot(kronuz::consensus::Identity id, std::uint64_t directory) {
		for (auto &loop : loops_)
			asio::post(loop.at.executor, [links = loop.links.get(), id, directory] { links->boot(id, directory); });
	}
	// The joins this host serves on its port, or null without HostTransportOptions::join.
	const JoinService *joins() const noexcept { return joins_.get(); }
	// Accepts on `acceptor`, a socket of loop 0, until stop(); each listening address its own.
	void serve(asio::ip::tcp::acceptor &acceptor) { task::spawn(loops_[0].at.scheduler, loops_[0].links->serve(acceptor)); }

	// On `loop`, the group's: queues a message for the member on `node`. A loop's frames go to
	// each connection's loop in one post once the running work yields. A group the host does not
	// store sends nothing.
	void send(std::uint32_t loop, LinkLane lane, FrameKind kind, Route route, kronuz::consensus::NodeId node,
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

	// Before serve(): the handler of `method` (D6). Calls of a method with none end unknown_method.
	void handle(rpc::MethodId method, Serve serve) {
		if (!method || (method == fetch_method && options_.rpc.reader))
			throw std::invalid_argument("host transport: method 0, or 1 with a fetch reader");
		serves_[method] = std::move(serve);
	}
	// On bulk_loop_of_node(node): starts a call on the lane to `node` (rpc::Lane::call), on its Bulk
	// connection, which it dials when there is none: any node with an address, sharing a group or
	// not. Its events run on this loop; `done` runs once, at once when the node has no address.
	RpcCall call(kronuz::consensus::NodeId node, rpc::MethodId method, rpc::CallOptions options, std::string request,
				 rpc::Events events) {
		return place(node, method, std::move(options), std::move(request), std::move(events), false);
	}
	// On the call's loop, each as rpc::Lane's own; a call that ended, or waits for its connection,
	// takes nothing (sendable 0).
	std::size_t sendable(RpcCall c) const {
		const auto *lane = lane_of(c);
		return lane ? lane->sendable(handle_of(c)) : 0;
	}
	void write(RpcCall c, std::string bytes, bool end) {
		if (auto *lane = lane_of(c))
			lane->send(handle_of(c), std::move(bytes), end);
	}
	void consume(RpcCall c, std::size_t n) {
		if (auto *lane = lane_of(c))
			lane->consume(handle_of(c), n);
	}
	void total(RpcCall c, std::uint64_t total) {
		if (auto *lane = lane_of(c))
			lane->total(handle_of(c), total);
	}
	void stop(RpcCall c, rpc::Code code, std::string_view text = {}) {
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

	// On bulk_loop_of_node(node) (D8): asks `node` for `name` on the lane, method 1. `done` runs once,
	// on this loop and never within this call: the bytes, nullopt when the node holds none, or an
	// error (io_error: the reader failed or the file is over its fetch_bytes; message_size: over
	// this host's; timed_out; resource_unavailable_try_again: `fetches` already await the node, a
	// drain refused it, or the reply did not fit the node's serving pool; connection_aborted: its
	// connection ended and no next one took it; not_connected). A fetch is a read: when its
	// connection ends under it, its Call sent, it asks once more, within the same fetch_deadline, on
	// a connection that is up or comes up; one whose Call never left is placed again, not asked
	// again (rpc-lane.md, D7). It ends
	// connection_aborted when the redial makes no connection, and, never asked again, when this
	// host drains, stops or removes the node (docs/mechanisms/rpc-lane.md, A fetch whose
	// connection ends).
	void fetch(kronuz::consensus::NodeId node, std::string name, FetchDone done) {
		if (!done || name.empty() || name.size() > rpc::chunk_bytes)
			throw std::invalid_argument("host transport: fetch");
		const auto k = bulk_loop_of_node(node);
		auto state = std::make_shared<Fetch>();
		state->node = node;
		state->name = std::move(name);
		state->deadline = rpc::Clock::now() + options_.rpc.fetch_deadline;
		state->done = std::move(done);
		auto &peer = loops_[k].rpc[node];
		if (peer.fetching >= options_.rpc.fetches)
			return fetched(k, *state, std::make_error_code(std::errc::resource_unavailable_try_again), std::nullopt);
		++peer.fetching;
		ask(k, state);
	}
	// On bulk_loop_of_node(node) (T3): keep a Bulk connection to `node`, dialing it when there is
	// none, whether or not they share a group, until as many release(node) calls; then lane_idle (D7).
	void hold(kronuz::consensus::NodeId node) {
		const auto k = bulk_loop_of_node(node);
		if (loops_[k].stopping || !loops_[k].links->routed(node))
			return;
		++loops_[k].rpc[node].holds;
		pump(k, node, LinkLane::Bulk);
		arm(k, node);
	}
	void release(kronuz::consensus::NodeId node) {
		const auto k = bulk_loop_of_node(node);
		auto &peer = loops_[k].rpc[node];
		if (peer.holds && !--peer.holds)
			arm(k, node);
	}
	// On `loop`: whether a connection to `node` on `which` is up.
	bool linked(std::uint32_t loop, kronuz::consensus::NodeId node, LinkLane which) const {
		const auto it = loops_.at(loop).lanes.find({node, which});
		return it != loops_.at(loop).lanes.end() && it->second.link;
	}
	// On `loop`: the wire version negotiated with `node` on `which` (Link::wire), 0 when it is down.
	std::uint32_t wire(std::uint32_t loop, kronuz::consensus::NodeId node, LinkLane which) const {
		const auto it = loops_.at(loop).lanes.find({node, which});
		return it != loops_.at(loop).lanes.end() && it->second.link ? it->second.link->wire : 0;
	}
	// From any thread, before stop(), for a graceful shutdown (T8): every lane sends Drain, its
	// calls end or get drain_deadline, and each Bulk connection closes gracefully once drained;
	// new calls end not_processed. lanes_drained(loop) says when the loop's lanes are closed.
	void drain() {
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
	bool lanes_drained(std::uint32_t loop) const {
		for (auto &[node, peer] : loops_.at(loop).rpc)
			if (peer.current.link || !peer.retired.empty())
				return false;
		return true;
	}
	// From any thread: every loop stops dialing and accepting and aborts its connections; calls
	// not yet on a connection end not_connected.
	void stop() {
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
	// On `loop`: its connections and their tasks are gone.
	bool drained(std::uint32_t loop) const { return loops_.at(loop).links->drained(); }

  private:
	// A stored group's open; `serial` rises with each store of the group (its loop's counter), so
	// a sender opens it again.
	struct Opening {
		GroupOpen open;
		std::uint64_t serial = 0;
	};
	struct Outgoing {
		kronuz::consensus::NodeId node;
		LinkLane lane;
		FrameKind kind;
		GroupId group;
		std::string frame;
		Opening open;
	};
	// A run of one group's frames for one connection in a post to another loop: what the send
	// bound releases once that loop queued them.
	struct Posted {
		kronuz::consensus::NodeId node;
		LinkLane lane;
		GroupId group;
		std::uint64_t data = 0;
		std::uint32_t frames = 0;
	};
	// A connection of the host, as its frames' group loops know it.
	struct Peer {
		kronuz::consensus::NodeId node = 0;
		LinkLane lane = LinkLane::Control;
		std::uint64_t generation = 0;
	};
	// A group this host stores, on its loop: its incarnation here and the serial of its open
	// (open_of gives the open itself).
	struct Stored {
		kronuz::consensus::NodeId incarnation = 0;
		std::uint64_t serial = 0;
	};
	// On a group loop, one connection: the stored groups whose peer open matched on it, each with
	// the source whose limits were reported last (0: none yet). A batch of a newer generation
	// empties it: the connection changed.
	struct Opened {
		std::uint64_t generation = 0;
		GroupTable<kronuz::consensus::NodeId> groups;
	};
	// One read's message and open frames for one loop, and the connection they came on.
	struct Batch {
		std::uint32_t from = 0;
		Peer peer;
		kronuz::consensus::Limits limits;  // the node limits the connection's peer sent in its hello
		std::vector<std::pair<Received, bool>> frames;  // the frame and whether it is an open
	};
	// The ready rings of a lane's sending groups: control, data.
	enum : int { control_ring = 0, data_ring = 1 };
	// A FIFO of frames in a vector: its storage goes once it empties, so a group waiting only for
	// credit holds none.
	struct Frames {
		std::vector<std::string> v;
		std::size_t head = 0;
		bool empty() const noexcept { return head == v.size(); }
		std::size_t size() const noexcept { return v.size() - head; }
		std::string &front() noexcept { return v[head]; }
		const std::string &front() const noexcept { return v[head]; }
		void push_back(std::string f) { v.push_back(std::move(f)); }
		void pop_front() {
			if (++head == v.size()) {
				std::vector<std::string>().swap(v);
				head = 0;
			} else if (head >= 16 && head * 2 >= v.size()) {
				v.erase(v.begin(), v.begin() + std::ptrdiff_t(head));
				head = 0;
			}
		}
	};
	// A group with something to send on a lane, or data sent and not yet credited; an idle group has none.
	struct Active {
		Frames control, data;
		std::uint64_t queued = 0, outstanding = 0;  // data bytes queued; sent and not yet credited
		Opening open;                               // the open of the latest frame queued
		GroupId next[2] = {};                       // the next group in each ring
		std::uint8_t in = 0;                        // the rings it is in, a bit each
	};
	using Owed = Owing::Record;
	// A FIFO of groups, linked through their Active records.
	struct Ring {
		GroupId head = 0, tail = 0;
		std::size_t size = 0;
	};
	// A group's frames held between its loop and a connection's: read and not yet taken by the
	// group loop (the receive bound), or posted and not yet queued on the connection's loop (the
	// send bound).
	struct Held {
		std::uint64_t data = 0;
		std::uint32_t frames = 0;  // control and open
	};
	// A link of a lane established while its group link lives, and the group frames read on it.
	struct Later {
		const Link *link = nullptr;
		std::vector<std::string> frames;
		GroupTable<Held> held;  // the receive bound over `frames`
	};
	// One lane to one peer node, on the loop that holds its connection.
	struct Lane {
		GroupTable<std::uint64_t> opened;  // the groups whose open the connection carries, by serial
		GroupTable<Active> active;
		Owing owed;  // what the host owes the peer on this connection
		GroupTable<Held> arriving;  // what the connection's frames hold until their group loop takes them
		Ring rings[2];
		const Link *link = nullptr;
		std::uint64_t generation = 0, dial_after = 0;
		std::uint64_t lost_since = 0;  // the first of the lost dials in a row, 0 after any other end
		// Control after a graceful close: the node is gone unless a link is up by this time (0: none).
		std::uint64_t confirm_until = 0;
		std::unique_ptr<asio::steady_timer> confirm;  // the redial's tick and its deadline
		bool dialing = false, lane_turn = false;  // lane_turn: Bulk's next chunk is the RPC lane's (D1)
		bool grouped = false;  // the connection carried a group's frame either way: no lane_idle (D7)
		// Links established while `link`, the group link, lives: they carry calls only, and the
		// group frames read on each wait for every older link's end (A lane's links).
		std::vector<Later> later;
	};
	// A call made before its connection is up.
	struct Made {
		rpc::MethodId method;
		rpc::CallOptions options;
		std::string request;
		rpc::Events events;
	};
	struct Pending {
		std::uint64_t id;
		Made call;
		rpc::Clock::duration timeout{};  // its deadline's span, for the late rule
		bool extended = false;
		bool again = false;  // a fetch's second ask (place)
	};
	// T7: deadline.h's rule, for call deadlines.
	static rpc::Clock::duration late_rule(rpc::Clock::duration late, rpc::Clock::duration timeout) {
		const auto ns = [](rpc::Clock::duration d) { return std::uint64_t(std::max<std::int64_t>(0, std::chrono::nanoseconds(d).count())); };
		return std::chrono::duration_cast<rpc::Clock::duration>(std::chrono::nanoseconds(late_extension(ns(late), ns(timeout))));
	}
	// One Bulk link's call table. `drain_by`: this end drained it, and it aborts then (`rotating`:
	// a rotation's, what it ends counts in rotate_aborted).
	struct Table {
		const Link *link = nullptr;
		std::unique_ptr<rpc::Lane> lane;
		std::optional<rpc::Clock::time_point> drain_by;
		bool rotating = false;
	};
	// A live call: its table and its handle there; none while it waits for a connection.
	struct Placed {
		rpc::Lane *on = nullptr;
		rpc::Handle handle = 0;
		bool again = false;  // a fetch's second ask, kept when a table hands it back
		bool unread = false;  // a peer's Drain that read none of this end's Calls handed it back once (D8)
	};
	// The lane to one peer node, on the loop of its connections: the counting Bulk link's call
	// table, the tables an end drained whose calls go on (rpc-lane.md, D2), the calls waiting for
	// a table, and each live call's place.
	struct RpcPeer {
		Table current;
		std::vector<Table> retired;  // oldest first
		std::vector<Pending> pending;
		std::unordered_map<std::uint64_t, Placed> calls;
		std::unique_ptr<asio::steady_timer> timer;
		std::optional<rpc::Clock::time_point> armed, redial, idle;
		std::size_t holds = 0;     // hold(node) without its release (T3)
		std::size_t fetching = 0;  // this host's fetches awaiting the peer (D8)
		bool feeding = false;
		Table *table_of(const Link &link) {
			if (current.link == &link)
				return &current;
			for (auto &t : retired)
				if (t.link == &link)
					return &t;
			return nullptr;
		}
		bool is_retired(const Link &link) const {
			return std::any_of(retired.begin(), retired.end(), [&](const Table &t) { return t.link == &link; });
		}
	};
	struct Loop {
		HostLoop at;
		std::unique_ptr<Links> links;
		Deliver deliver;
		ReportLimits report;
		NodeGone gone;
		std::map<std::pair<kronuz::consensus::NodeId, LinkLane>, Lane> lanes;
		std::vector<std::vector<Outgoing>> out;  // this loop's groups' frames, by connection loop
		// The send bound: what this loop's groups posted to another loop's connection, not yet queued there.
		std::map<std::pair<kronuz::consensus::NodeId, LinkLane>, GroupTable<Held>> posted;
		std::vector<Batch> in;                   // this read's frames, by group loop
		GroupTable<Stored> stored;               // the groups this host stores on this loop
		std::map<std::pair<kronuz::consensus::NodeId, LinkLane>, Opened> opened;  // by connection
		std::uint64_t serial = 0;
		HostTransportStats stats;
		bool flushing = false, stopping = false, draining = false;  // draining: drain() ran, calls end not_processed
		std::chrono::milliseconds rotate_by{};  // the last rotating reload's drain_by
		std::map<kronuz::consensus::NodeId, RpcPeer> rpc;  // by peer node, for the connections here
		std::uint64_t rpc_ids = 0;
		LaneStats lane_stats;
	};

	template <class F> void on(std::uint32_t loop, F f) {
		asio::post(loops_[loop].at.executor, std::move(f));
	}
	// The group opens again on every connection: a store or a forget.
	static void unopen(Loop &here, GroupId group) {
		for (auto &[peer, opened] : here.opened)
			opened.groups.erase(group);
	}
	// The group loop's queued frames, one post per connection loop.
	void flush(std::uint32_t k) {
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
	// The send bound: a group's frames posted to another loop's connection and not queued there
	// yet hold what that connection's queues admit, `data_queue` bytes (one frame when none is
	// held) and `control_queue` frames, so a connection loop held in the kernel holds its senders.
	bool hold_post(Loop &here, kronuz::consensus::NodeId node, LinkLane lane, GroupId group, bool data, std::size_t bytes) {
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
	// On the sending group loop, once the connection's loop queued a post: its frames leave the send bound.
	void release_posts(std::uint32_t k, const std::vector<Posted> &runs) {
		auto &posted = loops_[k].posted;
		for (const auto &r : runs)
			if (const auto it = posted.find({r.node, r.lane}); it != posted.end() && release(it->second, r.group, r.data, r.frames))
				posted.erase(it);
	}
	// A group's held frames go down by `data` bytes and `frames`; one holding nothing goes. True
	// when the table is then empty.
	static bool release(GroupTable<Held> &table, GroupId group, std::uint64_t data, std::uint32_t frames) {
		if (auto *held = table.find(group)) {
			held->data -= std::min(held->data, data);
			held->frames -= std::min(held->frames, frames);
			if (!held->data && !held->frames)
				table.erase(group);
		}
		return table.empty();
	}

	// The rings. A group is in `control` while it has a control frame, and in `data` while its
	// next data frame fits its credit (one always fits when nothing is outstanding).
	bool data_ready(const Active &a) const noexcept {
		return !a.data.empty() && (!a.outstanding || a.outstanding + a.data.front().size() <= options_.window);
	}
	static void push(Lane &lane, int ring, GroupId id, Active &a) {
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
	// The ring's head: its group and record, the one lookup a frame's feed makes.
	static std::pair<GroupId, Active *> pop(Lane &lane, int ring, HostTransportStats &stats) {
		auto &r = lane.rings[ring];
		const auto id = r.head;
		auto *a = lane.active.find(id);
		++stats.visited;
		a->in &= std::uint8_t(~(1u << ring));
		if (--r.size)
			r.head = a->next[ring];
		return {id, a};
	}
	// An Active with nothing left and in no ring goes.
	static void settle(Lane &lane, GroupId id, const Active &a) {
		if (!a.in && a.control.empty() && a.data.empty() && !a.outstanding)
			lane.active.erase(id);
	}
	// A removed node's queued frames go, each counted dropped.
	static void drop(Loop &here, Lane &lane) {
		for (auto &[id, a] : lane.active) {
			here.stats.dropped += a.control.size() + a.data.size();
			here.stats.uncredited -= a.outstanding;
		}
		lane.active.clear();
		for (auto &r : lane.rings)
			r = {};
	}
	// A batch's records join what the lane owes (Owing).
	void owe(Lane &lane, std::vector<Owed> owed, HostTransportStats &stats) {
		const auto held = lane.owed.held();
		stats.unanswered += lane.owed.add(std::move(owed), options_.closes);
		stats.owed += lane.owed.held();
		stats.owed -= held;
	}
	// A connection begins or ends: it carries no open, nothing is outstanding or owed, and the
	// rings are rebuilt from what is queued.
	void reset(Lane &lane, HostTransportStats &stats) {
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

	void enqueue(std::uint32_t k, std::vector<Outgoing> frames) {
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
	// Whether a live link of the lane counts: every link does but a Bulk one whose call table an end
	// drained, which waits for its replacement (rpc-lane.md, D2). A closing link counts until it ends.
	bool counted(std::uint32_t k, kronuz::consensus::NodeId node, LinkLane which, const Lane &lane) {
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
	// Feeds the lane's connections, and dials when no link of it counts.
	void pump(std::uint32_t k, kronuz::consensus::NodeId node, LinkLane which) {
		auto &here = loops_[k];
		auto &lane = here.lanes[{node, which}];
		feed_all(k, lane);
		if (counted(k, node, which, lane) || lane.dialing || here.stopping)
			return;
		if (const auto now = here.at.scheduler.now(); now < lane.dial_after) {
			// What waits on Bulk dials once the spacing passes, not at its calls' deadlines.
			if (which == LinkLane::Bulk && waiting(k, node) && !here.rpc[node].redial) {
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
	// On Bulk to `node`: calls or a hold wait for a connection, or groups' frames (a transfer's)
	// after lost dials, a peer's hello refusing the redial while its old link reads out: a window
	// of dead_after and one redial spacing from the first, as the old link reads out or dies by then.
	bool waiting(std::uint32_t k, kronuz::consensus::NodeId node) {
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
	// Links::dial in its halves: failed when it made no connection (refused, unreachable, or the
	// TLS handshake failed), lost when the hellos did not make it the link (the peer's dial won,
	// or they failed).
	enum class Dialed { up, lost, failed };
	static task::task<Dialed> dial(Links &links, kronuz::consensus::NodeId node, LinkLane which) {
		auto connection = co_await links.connect(node, which);
		if (!connection)
			co_return links.find(node, which) ? Dialed::lost : Dialed::failed;
		co_return co_await links.offer(node, which, std::move(connection)) ? Dialed::up : Dialed::lost;
	}
	std::size_t put(std::uint32_t k, Lane &lane, std::string_view frame) {
		lane.link->connection->send(frame);
		++loops_[k].stats.sent;
		return frame.size();
	}
	// Once the connection's queue is out, hands it up to `feed` bytes: control frames first, then
	// credit and closed, then data frames, so a control frame waits behind at most one data frame
	// and never behind what the lane owes. Each frame takes the head of one ring: no group is
	// looked at but the one it sends.
	void feed(std::uint32_t k, Lane &lane) {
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
	// A later link of the lane: its call table's frames alone, small ones first (D1's order without
	// groups), and the graceful close once it is drained.
	void feed_calls(std::uint32_t k, const Link &link) {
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
	// Every link of the lane: the group link with its groups, each later link with its calls.
	void feed_all(std::uint32_t k, Lane &lane) {
		if (lane.link)
			feed(k, lane);
		for (std::size_t i = 0; i < lane.later.size(); ++i)
			feed_calls(k, *lane.later[i].link);
	}
	// The link `link` of its lane can write again.
	void drained_out(std::uint32_t k, const Link &link) {
		auto &lane = loops_[k].lanes[{link.peer, link.lane}];
		if (lane.link == &link)
			feed(k, lane);
		else if (std::any_of(lane.later.begin(), lane.later.end(), [&](const Later &l) { return l.link == &link; }))
			feed_calls(k, link);
	}
	// The next record owed: its credit, then its closed. The records go once all are repaid.
	std::size_t repay(std::uint32_t k, Lane &lane, HostTransportStats &stats) {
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
	// Before a group's frame: its open, unless the connection carries the group's latest one.
	std::size_t open_first(std::uint32_t k, Lane &lane, GroupId group, const Active &a) {
		lane.grouped = true;
		auto &carried = lane.opened[group];
		if (carried == a.open.serial)
			return 0;
		carried = a.open.serial;
		return put(k, lane, encode_open(group, a.open.open));
	}

	void established(std::uint32_t k, const Link &link) {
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
		if (link.lane == LinkLane::Bulk)
			open_rpc(k, link, moved);
		if (moved)
			rotate(k, link);
		feed_all(k, lane);
	}
	// On loop k, a rotating reload: each link made under an older context moves.
	void rotate_links(std::uint32_t k, std::chrono::milliseconds by) {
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
	// A link moves off its context: on Bulk its call table drains by the rotation's drain_by and
	// the lane dials its replacement (make-before-break), and feed closes the old link gracefully
	// once drained; Control, or Bulk without the lane, closes gracefully now, its queued frames
	// first. A link already closing, or that this end drained, ends as it is.
	void rotate(std::uint32_t k, const Link &link) {
		auto &here = loops_[k];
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
	void ended(std::uint32_t k, const Link &link) {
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
	// The group link ended and the oldest later link takes its place: a new generation, the rings
	// rebuilt, credit and opens reset, then the group frames read on it go through the receive
	// path in order (A lane's links).
	void promote(std::uint32_t k, Lane &lane) {
		auto next = std::move(lane.later.front());
		lane.later.erase(lane.later.begin());
		lane.link = next.link;
		++lane.generation;
		reset(lane, loops_[k].stats);
		for (const auto &frame : next.frames)
			arrived(k, *next.link, frame);
		post_batches(k, *next.link);
	}
	// From any loop: every group loop hears that `node` is gone.
	void node_gone(kronuz::consensus::NodeId node) {
		for (std::uint32_t j = 0; j != groups_; ++j)
			on(j, [this, j, node] {
				auto &there = loops_[j];
				if (there.stopping || !there.gone)
					return;
				++there.stats.gone;
				there.gone(node);
			});
	}
	static std::uint64_t ns(std::chrono::nanoseconds d) { return std::uint64_t(std::max<std::int64_t>(0, d.count())); }
	// Control to `node` after a graceful close, each `redial` until its deadline: dials while no
	// link is up, and at the deadline, with none up, reports the node gone.
	void confirm(std::uint32_t k, kronuz::consensus::NodeId node) {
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
	// On the connection's loop, each frame: credit and closed apply here; a message or an open
	// joins its group loop's batch for this read; a lane frame goes to the call table at once (T5).
	void arrived(std::uint32_t k, const Link &link, std::string_view frame) {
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
	// A group's frame read on a later link waits there, under the receive bound as if it had
	// arrived, until every older link of the lane ended (promote). A link of no lane's (its node
	// removed) refuses it.
	void wait_frame(std::uint32_t k, const Link &link, Lane &lane, std::string_view frame) {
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
	// After each read: each loop's batch goes there in one post, the reader's own delivered here.
	// A later link's group frames wait (wait_frame), so it posts none.
	void read(std::uint32_t k, const Link &link) {
		auto &lane = loops_[k].lanes[{link.peer, link.lane}];
		if (lane.link != &link)
			return;
		post_batches(k, link);
		feed(k, lane);  // credit that arrived in this read
	}
	void post_batches(std::uint32_t k, const Link &link) {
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
	// On the group's loop: each open checked, each message frame through the per-frame rule to
	// the host; then the batch's data credit and the groups it refused back to its connection.
	void deliver(std::uint32_t k, Batch batch) {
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

	// A source's node limits, once per connection, before its first admitted frame there.
	static void report(Loop &here, kronuz::consensus::NodeId &last, const Route &route, const kronuz::consensus::Limits &limits) {
		if (last == route.source || !here.report)
			return;
		last = route.source;
		here.report(route.group, {route.source, limits});
	}
	// A peer's open on its connection: it opens the group there when the group is stored here and
	// every field matches; otherwise it closes it there (false: tell the peer).
	bool opening(Loop &here, const Stored *stored, bool current, Opened &connection, GroupId group, std::string_view frame) {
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

	// The RPC lane (docs/mechanisms/rpc-lane.md, On Bulk), on the connection's loop.
	rpc::Lane *rpc_lane(std::uint32_t k, const Link &link) {
		const auto it = loops_[k].rpc.find(link.peer);
		auto *t = it != loops_[k].rpc.end() ? it->second.table_of(link) : nullptr;
		return t ? t->lane.get() : nullptr;
	}
	const rpc::Lane *lane_of(RpcCall c) const {
		const auto &here = loops_[bulk_loop_of_node(c.node)];
		const auto it = here.rpc.find(c.node);
		if (it == here.rpc.end())
			return nullptr;
		const auto call = it->second.calls.find(c.id);
		return call != it->second.calls.end() && call->second.handle ? call->second.on : nullptr;
	}
	rpc::Lane *lane_of(RpcCall c) { return const_cast<rpc::Lane *>(std::as_const(*this).lane_of(c)); }
	rpc::Handle handle_of(RpcCall c) const { return loops_[bulk_loop_of_node(c.node)].rpc.at(c.node).calls.at(c.id).handle; }
	// A call's done, wrapped: the call leaves its peer's table and is counted, then the caller's runs.
	std::function<void(const rpc::Status &)> ending(std::uint32_t k, RpcCall c, std::function<void(const rpc::Status &)> done) {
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
	// call(); with `again`, a fetch's second ask, which only a connection that comes up takes: a
	// dial that makes none, or the end of its wait, ends it connection_aborted.
	RpcCall place(kronuz::consensus::NodeId node, rpc::MethodId method, rpc::CallOptions options, std::string request,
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
	// Hands a call to the peer's current table; its done may run within, and leaves no handle behind.
	static void begin(RpcPeer &peer, std::uint64_t id, Made made, bool again) {
		auto *on = peer.current.lane.get();
		const auto h = on->call(made.method, std::move(made.options), std::move(made.request), std::move(made.events));
		if (auto it = peer.calls.find(id); it != peer.calls.end())
			it->second = {on, h, again, it->second.unread};
	}
	// Ends every call still waiting for a connection; a fetch's second ask connection_aborted.
	static void fail(RpcPeer &peer, rpc::Outcome outcome) {
		auto pending = std::move(peer.pending);
		peer.pending.clear();
		for (auto &p : pending)
			p.call.events.done({p.again ? rpc::Outcome::connection_aborted : outcome});
	}
	// A dial made no connection: each fetch's second ask waiting for one ends connection_aborted.
	static void fail_again(RpcPeer &peer) {
		std::vector<rpc::Events> ended;
		std::erase_if(peer.pending, [&](Pending &p) {
			if (p.again)
				ended.push_back(std::move(p.call.events));
			return p.again;
		});
		for (auto &events : ended)
			events.done({rpc::Outcome::connection_aborted});
	}
	// A Bulk link is up: its call table, at the version the hellos agreed (T1), takes the calls
	// that waited for it, unless it moves at once (`moved`): they wait for the redial. A link with
	// the lane off ends them protocol_not_supported.
	void open_rpc(std::uint32_t k, const Link &link, bool moved) {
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
	// D7: a call `lane` handed back, never processed by the peer (a drain at either end, or its
	// connection's end before its Call queued), goes to the current table, or waits for one, a
	// fetch's second ask still one; when this host drains it ends not_processed, and not_connected
	// once it stops or the node is removed. D8: the second hand-back by a peer's Drain that read
	// none of this end's Calls ends it not_processed: that peer takes no call (its drain()).
	void requeued(std::uint32_t k, kronuz::consensus::NodeId node, const rpc::Lane &lane, rpc::Requeued r) {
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
	// Sends `link`'s Drain (D4) and retires its table (rpc-lane.md, D2): feed closes the connection
	// once it is drained, and it aborts `by` later if it is not (`rotating`: a rotation's, counted).
	// A table the peer drained first is drained here too, since the peer sends no Call after its
	// Drain. New calls go to the replacement, which a rotation dials at once and any other drain
	// while anything waits.
	void start_drain(std::uint32_t k, kronuz::consensus::NodeId node, const Link &link, std::chrono::milliseconds by,
					 bool rotating = false) {
		auto &here = loops_[k];
		auto &peer = here.rpc[node];
		auto *t = peer.table_of(link);
		if (!t || !t->lane || t->drain_by)
			return;
		++here.lane_stats.drains;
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
	// The current table moves to the retired ones and its link stops counting (D2).
	void retire(std::uint32_t k, kronuz::consensus::NodeId node, const Link &link) {
		auto &peer = loops_[k].rpc[node];
		if (peer.current.link != &link)
			return;
		peer.retired.push_back(std::move(peer.current));
		peer.current = {};
		loops_[k].links->supersede(link);
	}
	// D7: the peer's Bulk connection carries no group, no hold, no call and nothing waiting.
	bool lane_idle(std::uint32_t k, kronuz::consensus::NodeId node, const RpcPeer &peer) const {
		if (!peer.current.lane || peer.holds || !peer.calls.empty() || !peer.pending.empty())
			return false;
		const auto it = loops_[k].lanes.find({node, LinkLane::Bulk});
		return it != loops_[k].lanes.end() && it->second.link == peer.current.link && !it->second.grouped;
	}
	// A fetch across its calls: the first, and one more when a connection ends under it.
	struct Fetch {
		kronuz::consensus::NodeId node = 0;
		std::string name, bytes;
		rpc::Clock::time_point deadline;
		FetchDone done;
		RpcCall call;
		bool over = false, asked_again = false;
	};
	// One call of a fetch, on the connection to its node now or the next one.
	void ask(std::uint32_t k, const std::shared_ptr<Fetch> &state) {
		rpc::Events events;
		events.body = [this, state](std::string_view bytes, bool) {
			if (state->over)
				return;
			if (state->bytes.size() + bytes.size() > options_.rpc.fetch_bytes) {
				state->over = true;
				return stop(state->call, rpc::Code::message_size);
			}
			state->bytes.append(bytes);
			consume(state->call, bytes.size());
		};
		events.done = [this, k, state](const rpc::Status &status) {
			if (!ended_under(status))
				return end(k, *state, status);
			if (state->asked_again || rpc::Clock::now() >= state->deadline)
				return end(k, *state, {rpc::Outcome::connection_aborted});
			state->asked_again = true;  // a read is safe to ask again: the next connection serves it
			state->bytes.clear();
			on(k, [this, k, state] {
				auto &here = loops_[k];
				if (here.stopping || here.draining || !here.links->routed(state->node))
					return end(k, *state, {rpc::Outcome::connection_aborted});
				++here.lane_stats.fetches_asked_again;
				ask(k, state);
			});
		};
		const auto size = state->name.size();
		state->call = place(state->node, fetch_method, {.deadline = state->deadline, .total = size}, state->name,
							std::move(events), state->asked_again);
	}
	// A fetch's call ended with its connection, its Call gone out (connection_aborted). One still
	// waiting on the lane when the connection ends is handed back and placed again (requeued).
	static bool ended_under(const rpc::Status &status) { return status.outcome == rpc::Outcome::connection_aborted; }
	// A fetch's last call ended: it frees its `fetches` slot, and `done` gets the outcome.
	void end(std::uint32_t k, Fetch &state, const rpc::Status &status) {
		using std::errc;
		auto &here = loops_[k];
		if (auto it = here.rpc.find(state.node); it != here.rpc.end() && it->second.fetching)
			--it->second.fetching;
		switch (status.outcome) {
		case rpc::Outcome::ok:
			return fetched(k, state, {}, std::move(state.bytes));
		case rpc::Outcome::error:
			if (status.code == std::uint32_t(fetch_missing))
				return fetched(k, state, {}, std::nullopt);
			if (status.code == std::uint32_t(rpc::Code::overloaded))
				return fetched(k, state, std::make_error_code(errc::resource_unavailable_try_again), std::nullopt);
			return fetched(k, state, std::make_error_code(errc::io_error), std::nullopt);
		case rpc::Outcome::cancel:  // this end's stop: past fetch_bytes, or the deadline after the Call left
			if (status.code == std::uint32_t(rpc::Code::deadline_exceeded))
				return fetched(k, state, std::make_error_code(errc::timed_out), std::nullopt);
			return fetched(k, state, std::make_error_code(state.over ? errc::message_size : errc::io_error), std::nullopt);
		case rpc::Outcome::timed_out:
			return fetched(k, state, std::make_error_code(errc::timed_out), std::nullopt);
		case rpc::Outcome::not_processed:
			return fetched(k, state, std::make_error_code(errc::resource_unavailable_try_again), std::nullopt);
		case rpc::Outcome::connection_aborted:
			return fetched(k, state, std::make_error_code(errc::connection_aborted), std::nullopt);
		default:
			return fetched(k, state, std::make_error_code(errc::not_connected), std::nullopt);
		}
	}
	// A fetch's end: its done runs on the loop, never within the call that ended it.
	void fetched(std::uint32_t k, Fetch &state, std::error_code e, std::optional<std::string> bytes) {
		on(k, [done = std::move(state.done), e, bytes = std::move(bytes)]() mutable { done(e, std::move(bytes)); });
	}
	// `link` ended, or its node was removed: its table's calls end connection_aborted, and those
	// whose Call never queued are handed back (requeued).
	static void close_table(RpcPeer &peer, const Link &link) {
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
	static void close_tables(RpcPeer &peer) {
		if (peer.current.link)
			close_table(peer, *peer.current.link);
		while (!peer.retired.empty())
			close_table(peer, *peer.retired.front().link);
	}
	std::optional<rpc::Events> accept_rpc(std::uint32_t k, const Link &link, const rpc::Incoming &in) {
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
	// Method 1's server (D8): the name, then the file's bytes under the call's credit, or
	// fetch_missing, handler_failed (the reader or the read threw, or the read's size differs),
	// message_size (over fetch_bytes, before it is read) or overloaded (the reply does not fit the
	// serving pool). The reply's bytes count in the serving pool from before the read until the
	// call ends, so what a peer holds by not reading stays within rpc_serving_bytes.
	std::optional<rpc::Events> serve_fetch(RpcCall c, const rpc::Incoming &in) {
		if (in.total > rpc::chunk_bytes)
			return std::nullopt;
		struct State {
			std::string name, bytes;
			rpc::Charge held;
			std::size_t sent = 0;
			bool replying = false;
		};
		auto state = std::make_shared<State>();
		auto pump = [this, c, state] {
			while (state->replying && state->sent < state->bytes.size()) {
				const auto n = std::min(sendable(c), state->bytes.size() - state->sent);
				if (!n)
					return;
				write(c, state->bytes.substr(state->sent, n), state->sent + n == state->bytes.size());
				state->sent += n;
			}
		};
		rpc::Events events;
		events.credit = pump;
		events.body = [this, c, state, pump](std::string_view bytes, bool end) {
			state->name.append(bytes);
			consume(c, bytes.size());
			if (!end)
				return;
			std::optional<FetchFile> file;
			try {
				file = options_.rpc.reader(state->name);
			} catch (...) {
				return stop(c, rpc::Code::handler_failed);
			}
			if (!file)
				return stop(c, fetch_missing);
			if (file->size > options_.rpc.fetch_bytes)
				return stop(c, rpc::Code::message_size);
			if (file->size) {
				const auto n = std::size_t(file->size);
				if (!serving_.try_acquire(n, n))
					return stop(c, rpc::Code::overloaded);
				state->held = rpc::Charge(serving_, n);
				try {
					state->bytes = file->read();
				} catch (...) {
					return stop(c, rpc::Code::handler_failed);
				}
				if (state->bytes.size() != file->size)
					return stop(c, rpc::Code::handler_failed);
			}
			total(c, file->size);
			if (!file->size)
				return write(c, {}, true);
			state->replying = true;
			pump();
		};
		events.done = [state](const rpc::Status &) {
			std::string().swap(state->bytes);
			state->held = {};
		};
		return events;
	}
	// The lane has a frame to write: the connection is fed once the running work yields.
	void rpc_ready(std::uint32_t k, kronuz::consensus::NodeId node) {
		auto &peer = loops_[k].rpc[node];
		if (std::exchange(peer.feeding, true))
			return;
		on(k, [this, k, node] {
			loops_[k].rpc[node].feeding = false;
			feed_all(k, loops_[k].lanes[{node, LinkLane::Bulk}]);
		});
	}
	std::size_t put_rpc(std::uint32_t k, Connection &connection, rpc::Outgoing out) {
		connection.send(out.bytes);
		auto &stats = loops_[k].lane_stats;
		++stats.frames_out;
		stats.bytes_out += out.bytes.size();
		return out.bytes.size();  // the frame's charge returns here, at the connection's queue
	}
	void rpc_arrived(std::uint32_t k, const Link &link, std::string_view frame) {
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
	// The peer's timer, at its earliest deadline: a waiting call's, the lane's, or the redial.
	void arm(std::uint32_t k, kronuz::consensus::NodeId node) {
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
	void expire_rpc(std::uint32_t k, kronuz::consensus::NodeId node) {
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

	HostTransportOptions options_;
	rpc::ByteBudget serving_, calling_, outgoing_;  // the lane's pools, shared by every loop (D5); outlive every Lane
	std::uint32_t groups_, bulk_;  // the group loops, then the bulk loops, in loops_
	std::vector<Loop> loops_;
	std::shared_ptr<JoinService> joins_;  // shared by every loop's Links
	std::map<rpc::MethodId, Serve> serves_;          // set before serve(), then only read
};

// The Driver's Send for `group`, from its incarnation `local` to the member on `node`: Raft
// messages go on Control, an append carrying entries as data and every other message as control.
inline void send_message(HostTransport &transport, std::uint32_t loop, GroupId group, kronuz::consensus::NodeId local,
						 kronuz::consensus::NodeId node, const kronuz::consensus::Send &send,
						 const kronuz::consensus::Limits &limits = {}) {
	const auto *append = std::get_if<kronuz::consensus::AppendRequest>(&send.message);
	const auto kind = append && !append->entries.empty() ? FrameKind::data : FrameKind::control;
	transport.send(loop, LinkLane::Control, kind, {group, local, send.peer}, node, encode(send.message, limits));
}
// The Driver's SendTransfer for `group`, from its incarnation `local` to `peer` on `node`: one
// snapshot transfer frame (RFTXFR01), a data frame on Bulk within the group's credit.
inline void send_transfer(HostTransport &transport, std::uint32_t loop, GroupId group, kronuz::consensus::NodeId local,
						  kronuz::consensus::NodeId node, kronuz::consensus::NodeId peer, std::string_view frame) {
	transport.send(loop, LinkLane::Bulk, FrameKind::data, {group, local, peer}, node, frame);
}
// Whether a received message is a snapshot transfer frame (the Driver's transfer()), not a Receive:
// any RFTXFR version, so the channel refuses one this build does not read by name.
inline bool is_transfer(const Received &received) noexcept {
	return std::string_view(received.payload).substr(0, 6) == "RFTXFR";
}
// A received message as the Driver's Receive from its source incarnation; nullopt when its bytes
// do not decode. The transport admitted the source by the per-frame rule.
inline std::optional<kronuz::consensus::Receive> receive_message(const Received &received,
																  const kronuz::consensus::Limits &limits = {}) {
	try {
		return kronuz::consensus::Receive{received.route.source, decode(received.payload, limits)};
	} catch (const std::exception &) {
		return std::nullopt;
	}
}
} // namespace kronuz::consensus::transport

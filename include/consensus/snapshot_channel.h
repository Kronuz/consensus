/*
 * Copyright (c) 2026 Germán Méndez Bravo (Kronuz)
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in
 * all copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
 * THE SOFTWARE.
 */

#pragma once

#include "worker.h"
#include "snapshot_transfer.h"

#include <algorithm>
#include <deque>

namespace kronuz::consensus {

// Supplied by an authenticated, reliable, ordered transport. Identities must
// be fresh on every connection; frame fields alone authenticate nothing.
struct TrustedSession { NodeId peer; Identity local, remote; bool operator==(const TrustedSession&) const = default; };
enum class TransferReceive { Accepted, Busy, Closed };
struct TransferInput { TransferReceive result; std::size_t consumed; };
struct TransferOutput { TrustedSession session; Token token; std::span<const char> bytes; };

class SnapshotChannel {
public:
	// `resend`: how often an outgoing Begin goes again until Accepted (docs/mechanisms/snapshot-channel.md).
	explicit SnapshotChannel(Worker& worker, std::uint64_t timeout = 60000, std::uint64_t resend = Timing{}.rpc_timeout) : worker_(worker), timeout_(timeout), resend_(resend) {
		if (!timeout || !resend) { throw std::invalid_argument("invalid transfer timeout"); }
		channels_.reserve(worker.configuration().voters.empty() ? 0 : worker.configuration().voters.size() - 1);
		for (auto peer : worker.configuration().voters) { if (peer != worker.configuration().local) { channels_.emplace_back(peer); } }
	}
	SnapshotChannel(const SnapshotChannel&) = delete;
	SnapshotChannel& operator=(const SnapshotChannel&) = delete;
	void register_session(TrustedSession session) {
		if (worker_.closing()) { return; }
		auto channel = find(session.peer);
		if (session.peer == 0 || session.peer == worker_.configuration().local || session.local == Identity{} || session.remote == Identity{}) { throw std::invalid_argument("invalid trusted snapshot session"); }
		// A member added after founding, or any peer of a joiner, gets its channel when its
		// session opens (D5). Open sessions count against the node's member limit; a closed
		// channel of a peer no longer a member is reused (M9).
		if (!channel) {
			auto open = std::count_if(channels_.begin(), channels_.end(), [](const Channel& c) { return c.session.has_value(); });
			if (static_cast<std::size_t>(open) >= worker_.limits().members) { throw std::length_error("snapshot channel count exceeds the member limit"); }
			auto membership = worker_.membership();
			auto member = [&](NodeId peer) {
				return membership && std::any_of(membership->members.begin(), membership->members.end(), [&](const Member& x) { return x.incarnation == peer; });
			};
			for (auto& c : channels_) {
				if (!c.session && !c.control && !member(c.peer)) { c.peer = session.peer; drop_input(c); c.completed.reset(); channel = &c; break; }
			}
			if (!channel) { channel = &channels_.emplace_back(session.peer); }
		}
		if (channel->session) { session_closed(*channel->session); }
		channel->session = session; drop_input(*channel);
	}
	bool session_open(const TrustedSession& session) const { auto channel = find(session.peer); return channel && channel->session == session; }
	void session_closed(const TrustedSession& session) {
		auto channel = find(session.peer); if (!channel || channel->session != session) { return; }
		worker_.source_peer_failed(session.peer);
		auto selected = selected_frame(); auto closes_selected = selected && selected->peer == session.peer;
		if (sending_ && sending_->info.peer == session.peer) { worker_.source_failed(sending_->info.source); sending_.reset(); }
		if (receiving_ && receiving_->session == session) { receiving_->connected = false; cancel_receiving(); }
		if (data_ && data_->peer == session.peer) { data_.reset(); }
		channel->control.reset(); channel->completed.reset(); drop_input(*channel); channel->session.reset(); if (closes_selected) { selected_ = 0; }
	}
	TransferInput receive(const TrustedSession& session, std::span<const char> bytes) {
		auto channel = find(session.peer); if (!channel || channel->session != session) { return {TransferReceive::Closed, 0}; }
		if (worker_.closing() || worker_.fenced()) { close_fenced(); return {TransferReceive::Closed, 0}; }
		std::size_t consumed = 0;
		try {
			if (channel->used >= 12 && channel->used == frame_length(*channel)) {
				if (!process(*channel)) { return {TransferReceive::Busy, 0}; } drop_input(*channel); return {TransferReceive::Accepted, 0};
			}
			while (consumed < bytes.size()) {
				auto target = channel->used < 12 ? std::size_t{12} : frame_length(*channel);
				auto count = std::min(target - channel->used, bytes.size() - consumed);
				std::copy_n(bytes.data() + consumed, count, input(*channel) + channel->used); channel->used += count; consumed += count;
				// D9: the frame's buffer exists only while it arrives, at its declared length.
				if (channel->used == 12 && !channel->input) {
					channel->input = std::make_unique<char[]>(frame_length(*channel)); std::copy_n(channel->prefix.data(), 12, channel->input.get());
				}
				if (channel->used >= 12 && channel->used == frame_length(*channel)) {
					if (!process(*channel)) { return {TransferReceive::Busy, consumed}; } drop_input(*channel); return {TransferReceive::Accepted, consumed};
				}
			}
			return {TransferReceive::Accepted, consumed};
		} catch (const kronuz::journal::Corruption&) { session_closed(session); return {TransferReceive::Closed, consumed}; }
		catch (const std::invalid_argument&) { session_closed(session); return {TransferReceive::Closed, consumed}; }
	}
	std::optional<TransferOutput> outbound() {
		if (worker_.closing() || worker_.fenced()) { close_fenced(); return std::nullopt; }
		if (!selected_) {
			for (auto& channel : channels_) { if (channel.control) { selected_ = channel.control->token; break; } }
			if (!selected_ && data_) { selected_ = data_->token; }
		}
		auto frame = selected_frame(); if (!frame) { selected_ = 0; return std::nullopt; }
		auto channel = find(frame->peer); if (!channel || !channel->session) { throw std::logic_error("output without trusted session"); }
		return TransferOutput{*channel->session, frame->token, std::span<const char>(frame->bytes.data() + frame->offset, frame->bytes.size() - frame->offset)};
	}
	void consume_output(Token token, std::size_t bytes) {
		auto frame = selected_frame(); if (!frame || token != frame->token || !bytes || bytes > frame->bytes.size() - frame->offset) { throw std::invalid_argument("invalid transfer output consumption"); }
		frame->offset += bytes;
		if (frame->offset != frame->bytes.size()) { return; }
		if (data_ && data_->token == token) { data_.reset(); }
		else { for (auto& channel : channels_) { if (channel.control && channel.control->token == token) { channel.control.reset(); break; } } }
		selected_ = 0;
	}
	void run_one(Tick tick) {
		if (worker_.closing() || worker_.fenced()) { close_fenced(); return; }
		if (tick.now < now_) { return; } now_ = tick.now;
		for (auto& channel : channels_) {
			if (channel.session && channel.used >= 12) {
				auto session = *channel.session;
				try { if (channel.used == frame_length(channel) && process(channel)) { drop_input(channel); } }
				catch (const kronuz::journal::Corruption&) { session_closed(session); }
				catch (const std::invalid_argument&) { session_closed(session); }
			}
		}
		if (receiving_) {
			// A frame stamps its transfer at this tick's clock: receive() may run on a clock older than the frame's.
			if (receiving_->heard) { receiving_->active = now_; receiving_->heard = false; }
			if (receiving_->connected && !receiving_->final && now_ - receiving_->active >= timeout_) { session_closed(receiving_->session); }
			if (worker_.snapshot_validated(receiving_->id)) { worker_.request_install(receiving_->id); }
			if (auto result = worker_.pending_snapshot_result(); result && result->snapshot == receiving_->id) {
				auto channel = find(receiving_->session.peer);
				if (!receiving_->connected || !channel->session || channel->session != receiving_->session) { worker_.take_snapshot_result(); receiving_.reset(); }
				else if (!channel->control) {
					auto terminal = worker_.take_snapshot_result(); auto outcome = terminal->reason == SnapshotReason::Installed ? TransferOutcome::Installed : terminal->rejection == InstallRejectReason::CaughtUp ? TransferOutcome::CaughtUp : (terminal->receiver_term && *terminal->receiver_term) ? TransferOutcome::Rejected : TransferOutcome::Failed;
					std::string body(1, static_cast<char>(outcome)); body.append(7, '\0'); kronuz::journal::put64(body, terminal->receiver_term.value_or(0));
					channel->completed = std::make_unique<Completed>(Completed{receiving_->key, receiving_->descriptor, body});
					control(*channel, TransferKind::Result, receiving_->key, body); receiving_.reset();
				}
			}
			// After the final Chunk the receiver repeats Accepted each time its install moves: the
			// leader's flight counts it as progress (docs/mechanisms/snapshot-progress.md).
			if (receiving_ && receiving_->final && receiving_->connected && !receiving_->canceling) {
				auto channel = find(receiving_->session.peer); auto position = worker_.snapshot_position(receiving_->id);
				if (position != receiving_->position && channel->session == receiving_->session && !channel->control) { control(*channel, TransferKind::Accepted, receiving_->key, {}); receiving_->position = position; }
			}
		}
		auto source = worker_.snapshot_source();
		if (sending_ && (!source || source->source != sending_->info.source)) {
			auto channel = find(sending_->info.peer);
			if (data_ && data_->offset) { if (channel->session) { session_closed(*channel->session); } }
			else if (channel->session && !channel->control) { data_.reset(); control(*channel, TransferKind::Cancel, sending_->info.key, {}); sending_.reset(); }
			else if (!channel->session) { sending_.reset(); data_.reset(); }
			return;
		}
		if (!sending_ && source) {
			auto channel = find(source->peer); if (!channel->session) { worker_.source_failed(source->source); return; }
			if (channel->control) { return; }
			begin(*channel, *source); sending_ = std::make_unique<Sending>(*source); sending_->begun = now_; return;
		}
		// Until Accepted the Begin goes again each `resend`: the receiver answers a repeat as the first.
		if (sending_ && !sending_->accepted && now_ - sending_->begun >= resend_) {
			auto channel = find(sending_->info.peer);
			if (channel->session && !channel->control) { begin(*channel, sending_->info); sending_->begun = now_; }
			return;
		}
		// Up to the window's chunks in flight; each Credit retires the oldest (D18).
		if (sending_ && sending_->accepted && !sending_->final && !data_ && sending_->flights.size() < worker_.snapshot_window()) {
			auto chunk = worker_.source_chunk(sending_->flights.size()); if (!chunk) { return; }
			auto channel = find(sending_->info.peer); if (!channel->session) { return; }
			data_ = std::make_unique<Output>(make_frame(*channel, TransferKind::Chunk, sending_->info.key, transfer_chunk_body(chunk->chunk, chunk->offset, std::string_view(chunk->bytes.data(), chunk->bytes.size()), chunk->final)));
			sending_->flights.push_back({chunk->chunk, data_->token, chunk->offset + chunk->bytes.size(), chunk->final}); sending_->final = chunk->final;
		}
	}
	// After closing sessions, retain this adapter and service Worker/application
	// callbacks until drained before destroying it. Worker outlives the adapter.
	bool drained() const noexcept { return !receiving_; }
	std::optional<SnapshotId> incoming_snapshot() const { return receiving_ ? std::optional<SnapshotId>{receiving_->id} : std::nullopt; }
	std::size_t retained_bytes() const {
		std::size_t result = data_ ? data_->bytes.size() : 0;
		for (const auto& channel : channels_) { result += channel.used + (channel.control ? channel.control->bytes.size() : 0); } return result;
	}
	std::size_t buffer_capacity() const {
		std::size_t result = data_ ? data_->bytes.capacity() : 0;
		for (const auto& channel : channels_) { result += (channel.input ? frame_length(channel) : 0) + (channel.control ? channel.control->bytes.capacity() : 0); } return result;
	}
	std::size_t channel_count() const noexcept { return channels_.size(); }
	std::size_t chunks_in_flight() const noexcept { return sending_ ? sending_->flights.size() : 0; }
private:
	struct Output { NodeId peer; Token token; std::string bytes; std::size_t offset = 0; TransferKind kind = TransferKind::Begin; };
	struct Completed { SnapshotKey key; SnapshotDescriptor descriptor; std::string body; };
	struct Channel {
		explicit Channel(NodeId node) : peer(node) {}
		NodeId peer; std::optional<TrustedSession> session; std::array<char, 12> prefix{}; std::unique_ptr<char[]> input; std::size_t used = 0; std::unique_ptr<Output> control; std::unique_ptr<Completed> completed;
	};
	struct Flight { Token chunk, output; std::uint64_t next; bool final; };
	struct Sending { explicit Sending(SourceInfo source) : info(std::move(source)) {} SourceInfo info; std::uint64_t begun = 0; bool accepted = false, final = false; std::deque<Flight> flights; };
	struct Receiving { TrustedSession session; SnapshotId id; SnapshotKey key; SnapshotDescriptor descriptor; std::uint64_t offset, active; bool connected = true, final = false, canceling = false, heard = true; std::optional<std::uint64_t> position{}; };
	void cancel_receiving() {
		auto result = worker_.cancel_snapshot(receiving_->id);
		if (result == CancelResult::Pending || result == CancelResult::Canceled) { receiving_->canceling = true; }
	}
	void close_fenced() {
		// Worker fencing already invalidated storage and application ownership.
		for (auto& channel : channels_) { channel.session.reset(); channel.control.reset(); channel.completed.reset(); drop_input(channel); }
		receiving_.reset(); sending_.reset(); data_.reset(); selected_ = 0;
	}
	// Where the next byte of a channel's frame goes: the prefix, then the frame's own buffer.
	static char* input(Channel& channel) noexcept { return channel.used < 12 ? channel.prefix.data() : channel.input.get(); }
	static void drop_input(Channel& channel) noexcept { channel.used = 0; channel.input.reset(); }
	Channel* find(NodeId peer) { for (auto& channel : channels_) { if (channel.peer == peer) { return &channel; } } return nullptr; }
	const Channel* find(NodeId peer) const { for (const auto& channel : channels_) { if (channel.peer == peer) { return &channel; } } return nullptr; }
	std::size_t frame_length(const Channel& channel) const {
		std::string_view prefix(channel.prefix.data(), 12); received("transfer frame", [&] { return kronuz::journal::judge(transfer_format, prefix); });
		if (prefix.substr(0, 8) != "RFTXFR01") { throw kronuz::journal::Corruption("invalid frame magic"); }
		prefix.remove_prefix(8); auto size = kronuz::journal::get32(prefix); if (size < transfer_header_bytes || size > maximum_transfer_bytes) { throw kronuz::journal::Corruption("invalid frame bound"); } return size;
	}
	Output make_frame(const Channel& channel, TransferKind kind, SnapshotKey key, std::string_view body) {
		if (next_output_ == std::numeric_limits<Token>::max()) { throw std::length_error("transfer output token exhausted"); }
		auto& configuration = worker_.configuration(); auto& session = *channel.session;
		return {channel.peer, ++next_output_, encode_transfer(kind, {configuration.cluster, configuration.configuration, session.local, session.remote, configuration.local, channel.peer, key}, body), 0, kind};
	}
	void begin(Channel& channel, const SourceInfo& source) {
		auto policy = worker_.snapshot_policy(); if (!policy) { throw std::logic_error("source without snapshot policy"); }
		control(channel, TransferKind::Begin, source.key, encode_snapshot(source.descriptor, *policy));
	}
	void control(Channel& channel, TransferKind kind, SnapshotKey key, std::string_view body) { if (channel.control) { throw std::logic_error("transfer control output occupied"); } channel.control = std::make_unique<Output>(make_frame(channel, kind, key, body)); }
	Output* selected_frame() { if (data_ && data_->token == selected_) { return &*data_; } for (auto& channel : channels_) { if (channel.control && channel.control->token == selected_) { return &*channel.control; } } return nullptr; }
	bool process(Channel& channel) {
		using namespace kronuz::journal;
		auto frame = decode_transfer(std::string_view(channel.input.get(), channel.used)); auto& envelope = frame.envelope; auto& configuration = worker_.configuration(); auto& session = *channel.session;
		if (envelope.cluster != configuration.cluster || envelope.configuration != configuration.configuration || envelope.source != session.peer || envelope.destination != configuration.local || envelope.source_session != session.remote || envelope.destination_session != session.local) { throw Corruption("unbound transfer session"); }
		auto key = envelope.key;
		switch (frame.kind) {
		case TransferKind::Begin: {
			auto policy = worker_.snapshot_policy(); if (!policy) { throw Corruption("snapshot reception disabled"); }
			auto descriptor = decode_snapshot(frame.body, *policy); if (LogBoundary{descriptor.through, descriptor.term} != key.boundary) { throw Corruption("snapshot boundary mismatch"); }
			if (receiving_ && receiving_->session == session && receiving_->key == key && receiving_->canceling) {
				if (receiving_->descriptor != descriptor) { throw Corruption("conflicting canceling Begin"); } return true;
			}
			if (channel.control) { return false; }
			if (channel.completed && channel.completed->key == key) {
				if (channel.completed->descriptor != descriptor) { throw Corruption("conflicting completed Begin"); }
				control(channel, TransferKind::Result, key, channel.completed->body); return true;
			}
			if (receiving_) {
				if (receiving_->session != session || receiving_->key != key) { return false; }
				if (receiving_->descriptor != descriptor) { throw Corruption("conflicting Begin"); }
				control(channel, TransferKind::Accepted, key, {}); return true;
			}
			auto id = worker_.reserve_snapshot({session.peer, key.leader_term, key.transfer, key.transfer, descriptor}); if (!id) { return false; }
			receiving_ = std::make_unique<Receiving>(Receiving{session, *id, key, descriptor, 0, now_}); control(channel, TransferKind::Accepted, key, {}); return true;
		}
		case TransferKind::Accepted:
			if (sending_ && sending_->info.peer == session.peer && sending_->info.key == key) {
				// Repeated after the final Credit, it reports the receiver's install moving.
				if (sending_->accepted && sending_->final && sending_->flights.empty()) { worker_.source_installing(sending_->info.source); }
				sending_->accepted = true;
			} return true;
		case TransferKind::Chunk: {
			if (!receiving_ || receiving_->session != session || receiving_->key != key || receiving_->final) { throw Corruption("unowned Chunk"); }
			auto body = frame.body; auto token = get64(body); auto offset = get64(body); auto count = get32(body); auto final = body[0] != 0; body.remove_prefix(4);
			if (offset != receiving_->offset || count > receiving_->descriptor.application_bytes - offset || (!final && !count) || (final && offset + count != receiving_->descriptor.application_bytes)) { throw Corruption("invalid sequential Chunk"); }
			if (receiving_->canceling) { receiving_->offset += count; receiving_->final = final; return true; }
			// Credits are cumulative: an unsent one is replaced by the next chunk's (D18).
			auto replaces = channel.control && channel.control->kind == TransferKind::Credit && !channel.control->offset && selected_ != channel.control->token;
			if (channel.control && !replaces) { return false; }
			auto offered = worker_.offer_snapshot_chunk(receiving_->id, offset, body, final); if (offered.result == SubmitResult::Busy) { return false; }
			if (offered.result != SubmitResult::Accepted) { throw Corruption("receiver cannot accept Chunk"); }
			receiving_->offset = offered.next_offset; receiving_->final = final; receiving_->heard = true; if (final) { receiving_->position = worker_.snapshot_position(receiving_->id); } if (replaces) { channel.control.reset(); } control(channel, TransferKind::Credit, key, transfer_chunk_body(token, offered.next_offset, {}, final, true)); return true;
		}
		case TransferKind::Credit: {
			if (!sending_ || sending_->info.peer != session.peer || sending_->info.key != key) { return true; }
			auto body = frame.body; auto token = get64(body); auto next = get64(body); get32(body); auto final = body[0] != 0;
			// A Credit retires every flight up to the chunk it names.
			auto& flights = sending_->flights; auto credited = std::find_if(flights.begin(), flights.end(), [&](const Flight& f) { return f.chunk == token; });
			if (credited == flights.end() || credited->next != next || credited->final != final || (data_ && data_->token == credited->output)) { throw Corruption("unmatched Credit"); }
			for (auto retired = credited - flights.begin() + 1; retired; --retired) {
				if (worker_.consume_source(sending_->info.source, flights.front().chunk) != ValidationAck::Accepted) { return true; } flights.pop_front();
			}
			return true;
		}
		case TransferKind::Result: {
			auto outcome = static_cast<TransferOutcome>(static_cast<unsigned char>(frame.body[0])); auto body = frame.body.substr(8); auto term = get64(body);
			if (!term) { if (outcome != TransferOutcome::Failed) { throw Corruption("result has no durable term"); } if (sending_ && sending_->info.peer == session.peer && sending_->info.key == key) { worker_.source_failed(sending_->info.source); } return true; }
			if (outcome == TransferOutcome::Failed) { throw Corruption("unexpected failure term"); }
			auto reply = outcome == TransferOutcome::Installed ? SnapshotReply::Installed : outcome == TransferOutcome::CaughtUp ? SnapshotReply::CaughtUp : SnapshotReply::Rejected;
			SnapshotResponse response{term, key, reply}; if (!valid_snapshot_response(response)) { throw Corruption("invalid durable result"); }
			auto result = worker_.try_submit(Receive{session.peer, response}); return result == SubmitResult::Accepted || result == SubmitResult::Fenced;
		}
		case TransferKind::Cancel:
			if (receiving_ && receiving_->session == session && receiving_->key == key) { cancel_receiving(); } return true;
		} throw Corruption("unsupported frame");
	}
	Worker& worker_; std::uint64_t timeout_, resend_, now_ = 0; Token next_output_ = 0, selected_ = 0;
	// D9: a transfer's state, its frames and a peer's last result exist only while in use.
	std::vector<Channel> channels_; std::unique_ptr<Output> data_; std::unique_ptr<Sending> sending_; std::unique_ptr<Receiving> receiving_;
};

} // namespace kronuz::consensus

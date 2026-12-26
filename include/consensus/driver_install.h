// Driver's images: a checkpoint's capture read into the Worker, and transfers through the snapshot channel (docs/DRIVER.md, Install)
#pragma once

#include "driver.h"

namespace kronuz::consensus {

template <class Sink>
inline bool Driver<Sink>::reserve(Group& g, Waiter& x) {
	auto& w = *g.worker;
	std::optional<CheckpointId> id;
	try { id = w.reserve_checkpoint(x.cap); } catch (...) { complete(g, x, std::current_exception()); return true; }
	if (!id) { return false; }
	try {
		auto metadata = x.metadata(x.capture);
		metadata.request = x.request;
		w.attach_capture(*id, metadata);
	} catch (...) {
		try { (void)w.cancel_checkpoint(*id); } catch (...) {}
		complete(g, x, std::current_exception()); return true;
	}
	x.checkpoint = id; x.admitted = true;
	x.chunk.resize(chunk_bytes); x.ahead.resize(chunk_bytes);
	return true;
}

template <class Sink>
inline bool Driver<Sink>::offer(Group& g, Waiter& x) {
	auto& w = *g.worker;
	if (x.offered_final || !w.checkpoint_active(*x.checkpoint)) { return false; }
	try {
		if (!x.chunk_loaded) {
			const auto first = x.read(x.capture, std::span<char>(x.chunk.data(), x.chunk.size()));
			x.chunk.resize(first); x.chunk_loaded = true;
			const auto next = first ? x.read(x.capture, std::span<char>(x.ahead.data(), x.ahead.size())) : 0;
			x.ahead.resize(next); x.chunk_final = next == 0;
		}
		const auto result = w.offer_application_chunk(*x.checkpoint, std::string_view(x.chunk.data(), x.chunk.size()), x.chunk_final);
		if (result != SubmitResult::Accepted) { return false; }
		if (x.chunk_final) { x.offered_final = true; std::vector<char>().swap(x.chunk); std::vector<char>().swap(x.ahead); return true; }
		std::swap(x.chunk, x.ahead);
		x.ahead.resize(chunk_bytes);
		const auto next = x.read(x.capture, std::span<char>(x.ahead.data(), x.ahead.size()));
		x.ahead.resize(next); x.chunk_final = next == 0;
		return true;
	} catch (...) {
		if (x.kind == Kind::open) { abandon_capture(g, "consensus: the founding's capture failed before its publication"); }
		else { try { (void)w.cancel_checkpoint(*x.checkpoint); } catch (...) {} }
		complete(g, x, std::current_exception());
		return true;
	}
}

template <class Sink>
inline bool Driver<Sink>::feed(Group& g, Waiter& x) {
	if (!x.checkpoint) {
		x.checkpoint = g.worker->capture_checkpoint();
		if (!x.checkpoint) { return false; }
		x.chunk.resize(chunk_bytes); x.ahead.resize(chunk_bytes);
	}
	return offer(g, x);
}

template <class Sink>
inline void Driver<Sink>::abandon_capture(Group& g, std::string reason) {
	if (!g.worker->abandon_capture(reason)) { return; }
	g.fence_reason = std::move(reason); g.fence_seen = true;
}

template <class Sink>
inline auto Driver<Sink>::installing(Group& g) -> Install& {
	if (!g.install) { g.install = std::make_unique<Install>(*g.worker, g.timing.snapshot_timeout); }
	return *g.install;
}

template <class Sink>
inline void Driver<Sink>::validation(GroupId id, Token token, bool valid) {
	on_loop();
	auto* g = live(id);
	if (!g || !g->install) { count_drop(id); return; }
	g->install->answer.emplace(token, valid); mark_ready(*g);
}

template <class Sink>
inline Identity Driver<Sink>::session_identity(NodeId incarnation) {
	Identity id{'D', 'X', 'F', 'R'};
	for (unsigned i = 0; i < 8; ++i) { id[8 + i] = static_cast<char>(incarnation >> (8 * i)); }
	return id;
}

template <class Sink>
inline TrustedSession Driver<Sink>::session(const Group& g, NodeId peer) const {
	return {peer, session_identity(g.worker->configuration().local), session_identity(peer)};
}

template <class Sink>
inline bool Driver<Sink>::open_session(Install& in, const TrustedSession& session) {
	if (in.channel.session_open(session)) { return true; }
	try { in.channel.register_session(session); return true; } catch (const std::exception&) { return false; }
}

template <class Sink>
inline bool Driver<Sink>::install_step(Group& g) {
	auto& w = *g.worker;
	if (!g.install && !(w.snapshot_policy() && w.snapshot_source())) { return false; }
	auto& in = installing(g);
	bool progress = false;
	if (in.answer) {
		auto [token, valid] = *in.answer; in.answer.reset();
		auto id = in.channel.incoming_snapshot();
		bool taken = false;
		if (id && token && token == in.validating) {
			if (valid) { taken = w.validation_succeeded(*id, token) == ValidationAck::Accepted; }
			else { const auto result = w.reject_snapshot_validation(*id); taken = result == CancelResult::Canceled || result == CancelResult::Pending; }
		}
		if (taken) { in.validating = 0; } else { ++g.dropped; }
		progress = true;
	}
	while (!in.frames.empty()) {
		auto& [source, frame] = in.frames.front();
		const auto peer = session(g, source);
		// A frame the host transport carried arrives whole: its length prefix is its size.
		std::string_view prefix(frame);
		const bool whole = prefix.size() >= 12 && prefix.substr(0, 8) == "RFTXFR01" && [&] { prefix.remove_prefix(8); return kronuz::journal::get32(prefix) == frame.size(); }();
		if (!whole || !open_session(in, peer)) { in.frames.pop_front(); ++g.dropped; progress = true; continue; }
		const auto result = in.channel.receive(peer, frame);
		if (result.consumed || result.result == TransferReceive::Accepted) { in.active = scheduler_.now(); }
		frame.erase(0, result.consumed);
		if (frame.empty() || result.result == TransferReceive::Closed) { in.frames.pop_front(); progress = true; }
		if (result.result == TransferReceive::Closed) { ++g.dropped; continue; }
		if (result.result == TransferReceive::Busy) { break; }
	}
	if (auto source = w.snapshot_source()) { open_session(in, session(g, source->peer)); }
	in.channel.run_one(tick(g));
	while (auto out = in.channel.outbound()) {
		sink_(g.id, SendTransfer{out->session.peer, std::string(out->bytes.data(), out->bytes.size())});
		in.channel.consume_output(out->token, out->bytes.size());
		progress = true;
	}
	// The readback's chunks passed their CRC32C; the application validates the whole image.
	while (auto view = w.validation_chunk()) {
		if (w.consume_validation(view->snapshot, view->chunk) != ValidationAck::Accepted) { break; }
		progress = true;
		if (!view->verified_eof) { continue; }
		auto context = w.snapshot_context(view->snapshot);
		auto* image = w.snapshot_image(view->snapshot);
		if (!context || !image) { throw std::logic_error("a validation without its image"); }
		in.validating = view->chunk;
		sink_(g.id, ValidateImage{view->chunk, {context->descriptor.through, context->descriptor.term}, context->authenticated_peer, *image});
	}
	return progress;
}

}  // namespace kronuz::consensus

// Worker's snapshot source: an image read and sent to a peer, credited chunk by chunk
#pragma once

#include "worker.h"

namespace kronuz::consensus {

inline std::optional<SourceInfo> Worker::snapshot_source() const {
	if (closing_ || fenced() || !source_ || (source_->phase != SourcePhase::Streaming && source_->phase != SourcePhase::AwaitResult) || !core_->snapshot_sending(source_->peer, source_->key)) { return std::nullopt; }
	return SourceInfo{SourceId(source_owner_, source_->token), source_->peer, source_->key, source_->descriptor};
}

inline std::optional<SourceChunk> Worker::source_chunk(std::size_t index) const {
	if (!snapshot_source() || index >= source_->ready) { return std::nullopt; }
	auto slot = (source_->head + index) % source_->slots.size(); auto& chunk = source_->slots[slot];
	return SourceChunk{SourceId(source_owner_, source_->token), chunk.view, chunk.offset, std::span<const char>(source_->buffer.data() + slot * 65536, chunk.count), chunk.final};
}

inline ValidationAck Worker::consume_source(const SourceId& id, Token chunk) {
	if (fenced()) { return ValidationAck::Fenced; }
	refresh_source();
	if (!source_ || id.owner_ != source_owner_ || id.token_ != source_->token || !source_->ready || source_->slots[source_->head].view != chunk) { return ValidationAck::Stale; }
	auto& oldest = source_->slots[source_->head]; source_->offset += oldest.count; auto final = oldest.final; oldest = {};
	source_->head = (source_->head + 1) % source_->slots.size(); --source_->ready;
	if (final) { source_->phase = SourcePhase::AwaitResult; }
	source_progressed(); return ValidationAck::Accepted;
}

inline ValidationAck Worker::source_installing(const SourceId& id) {
	if (fenced()) { return ValidationAck::Fenced; }
	refresh_source();
	if (!source_ || id.owner_ != source_owner_ || id.token_ != source_->token || source_->phase != SourcePhase::AwaitResult) { return ValidationAck::Stale; }
	source_progressed(); return ValidationAck::Accepted;
}

inline ValidationAck Worker::source_peer_failed(NodeId peer) {
	if (fenced()) { return ValidationAck::Fenced; }
	refresh_source(); if (!source_ || source_->peer != peer) { return ValidationAck::NotReady; }
	return source_failed(SourceId(source_owner_, source_->token));
}

inline ValidationAck Worker::source_failed(const SourceId& id) {
	if (fenced()) { return ValidationAck::Fenced; }
	refresh_source();
	if (!source_ || id.owner_ != source_owner_ || id.token_ != source_->token) { return ValidationAck::Stale; }
	source_->verifier.reset(); source_->reader.reset(); source_->ready = 0; source_->phase = SourcePhase::Failed;
	return ValidationAck::Accepted;
}

inline Worker::Source::Source(kronuz::journal::PublishedArtifactSelection selected, NodeId destination, SnapshotKey flight, Token identity, SnapshotDescriptor image, std::uint32_t window)
	: selection(std::move(selected)), peer(destination), key(flight), token(identity), descriptor(image), buffer(std::size_t{window} * 65536), slots(window) {}

inline void Worker::refresh_source() {
	if (source_ && (!core_ || !core_->snapshot_active(source_->peer, source_->key))) { source_.reset(); }
}

inline bool Worker::source_runnable() const {
	if (!snapshot_limits_ || !core_ || core_->role() != Role::Leader) { return false; }
	if (source_) {
		if (source_->phase == SourcePhase::AwaitResult || (source_->phase == SourcePhase::Streaming && source_->full())) { return false; }
		if (source_->phase == SourcePhase::Ready || source_->phase == SourcePhase::Failed) { return !core_->busy() && output_.empty() && !completion_ && !persist_ && !application_ && !cutover_debt_; }
		return true;
	}
	if (core_->busy() || !output_.empty() || completion_ || persist_ || application_ || cutover_debt_) { return false; }
	for (auto peer : core_->peers()) { if (core_->awaiting_snapshot(peer)) { return true; } }
	return false;
}

inline void Worker::source_progressed() {
	if (core_->snapshot_active(source_->peer, source_->key)) { ingest(core_->step(SnapshotProgress{source_->peer, source_->key})); }
}

inline void Worker::source_one() {
	refresh_source();
	if (!source_) {
		const auto peers = core_->peers();
		for (std::size_t checked = 0; checked < peers.size(); ++checked) {
			auto peer = peers[source_next_ % peers.size()]; source_next_ = (source_next_ + 1) % peers.size(); auto key = core_->awaiting_snapshot(peer); if (!key) { continue; }
			if (core_->busy() || !output_.empty() || completion_ || persist_ || application_ || cutover_debt_) { return; }
			auto selected = store_.select_published_dependency(0);
			if (!published_ || !published_->format || *published_->format != snapshot_limits_->application_format || published_->boundary != key->boundary || core_->base_boundary() != key->boundary || !selected || selected->generation() != published_->generation || selected->descriptor().length > snapshot_limits_->application_bytes) { ingest(core_->step(SnapshotTransferFailed{peer, *key})); return; }
			if (next_source_ == std::numeric_limits<Token>::max()) { throw std::length_error("source identity exhausted"); }
			const auto& artifact = selected->descriptor(); SnapshotDescriptor descriptor{configuration_.cluster, configuration_.configuration, *published_->format, key->boundary.index, key->boundary.term, artifact.length, artifact.checksum, core_->snapshot_membership(peer)};
			source_ = std::make_unique<Source>(std::move(*selected), peer, *key, ++next_source_, descriptor, snapshot_limits_->window); return;
		}
		return;
	}
	auto& source = *source_;
	if (source.phase == SourcePhase::Opening) {
		if (scheduling_.async_storage) {
			auto job = store_.begin_published_open(source.selection);
			if (job) { start_maintenance_io(*job, MaintenanceKind::SourceOpen); } else { source.phase = SourcePhase::Failed; }
			return;
		}
		source.verifier = store_.begin_published_verification(source.selection);
		if (source.verifier) { source.phase = SourcePhase::Verifying; } else { source.phase = SourcePhase::Failed; }
	} else if (source.phase == SourcePhase::Verifying) {
		if (source.verifier->offset() < source.descriptor.application_bytes) { if (scheduling_.async_storage) { start_maintenance_io(source.verifier->begin_read_next(65536), MaintenanceKind::SourceVerify); } else { source.verifier->read_next(source.chunk(0)); source_progressed(); } }
		else { source.reader.emplace(std::move(*source.verifier).finish()); source.verifier.reset(); source.phase = SourcePhase::Ready; }
	} else if (source.phase == SourcePhase::Ready || source.phase == SourcePhase::Failed) {
		if (core_->busy() || !output_.empty() || completion_ || persist_ || application_ || cutover_debt_) { return; }
		if (source.phase == SourcePhase::Failed || source.selection.generation() != store_.frontier().generation || core_->base_boundary() != source.key.boundary) { auto peer = source.peer; auto key = source.key; source_.reset(); ingest(core_->step(SnapshotTransferFailed{peer, key})); }
		else { source.phase = SourcePhase::Streaming; ingest(core_->step(SnapshotSourceReady{source.peer, source.key})); refresh_source(); }
	} else if (source.phase == SourcePhase::Streaming && !source.full()) {
		if (!core_->snapshot_sending(source.peer, source.key)) { return; }
		if (next_source_chunk_ == std::numeric_limits<Token>::max()) { throw std::length_error("source chunk identity exhausted"); }
		auto final = source.read == source.descriptor.application_bytes; auto length = static_cast<std::size_t>(std::min<std::uint64_t>(65536, source.descriptor.application_bytes - source.read));
		if (scheduling_.async_storage && !final) { start_maintenance_io(source.reader->begin_read_at(source.read, length), MaintenanceKind::SourceRead); return; }
		auto slot = source.tail(); auto count = final ? 0 : source.reader->read_at(source.read, source.chunk(slot).first(length));
		source.slots[slot] = {++next_source_chunk_, source.read, count, final}; source.read += count; source.read_final = final; ++source.ready;
	}
}

}  // namespace kronuz::consensus

// Worker's checkpoints: a local one's reservation, chunks and end, and the maintenance that stores a checkpoint or an install step by step, and reclaims
#pragma once

#include "worker.h"

namespace kronuz::consensus {

inline std::optional<CheckpointId> Worker::reserve_checkpoint(std::uint64_t application_cap) {
	if (!kronuz::journal::detail::resources_fit(checkpoint_floor(application_cap), replacement_pool_)) { throw checkpoint_exceeds_pool(); }
	if (!ready() || checkpoint_ || snapshot_result_) { return std::nullopt; }
	if (next_checkpoint_ == std::numeric_limits<Token>::max()) { throw std::length_error("checkpoint identity exhausted"); }
	auto replacement = store_.reserve_replacement(application_cap, checkpoint_detail::maximum_size(limits_));
	if (!replacement) { return std::nullopt; }
	auto token = ++next_checkpoint_;
	try { checkpoint_ = std::make_unique<Checkpoint>(*replacement, token, application_cap, checkpoint_detail::maximum_size(limits_)); }
	catch (...) { store_.cancel_replacement(*replacement); throw; }
	return CheckpointId(checkpoint_owner_, token);
}

inline void Worker::attach_capture(const CheckpointId& id, CaptureMetadata capture) {
	auto& operation = checkpoint(id);
	if (operation.phase != Phase::Reserved || !capture.through || !capture.term) { throw std::invalid_argument("invalid checkpoint capture phase or boundary"); }
	std::get<Local>(operation.mode).capture = capture; operation.phase = Phase::BeginApplication;
}

inline SubmitResult Worker::offer_application_chunk(const CheckpointId& id, std::string_view bytes, bool final) {
	if (closing_) { return SubmitResult::Busy; }
	auto& operation = checkpoint(id);
	if (operation.cancel_reason) { return SubmitResult::Busy; }
	if ((operation.phase != Phase::BeginApplication && operation.phase != Phase::Application) || operation.final_offered) {
		throw std::invalid_argument("checkpoint no longer accepts application chunks");
	}
	if (bytes.size() > 65536 || bytes.size() > operation.application_cap - operation.offered_bytes) { throw std::length_error("checkpoint application chunk bound"); }
	if (operation.chunk) { return SubmitResult::Busy; }
	operation.chunk.emplace(); std::copy(bytes.begin(), bytes.end(), operation.chunk->bytes.begin());
	operation.chunk->length = bytes.size(); operation.chunk->final = final;
	operation.offered_bytes += bytes.size(); operation.final_offered = final;
	return SubmitResult::Accepted;
}

inline bool Worker::checkpoint_active(const CheckpointId& id) const noexcept {
	return !fenced() && id.owner_ == checkpoint_owner_ && checkpoint_ && id.token_ == checkpoint_->token && std::holds_alternative<Local>(checkpoint_->mode);
}

inline CancelResult Worker::cancel_checkpoint(const CheckpointId& id) {
	if (!checkpoint_active(id)) { return CancelResult::Stale; }
	if (publication_started(checkpoint_->phase)) { return CancelResult::TooLate; }
	if (checkpoint_->cancel_reason) { return CancelResult::Pending; }
	if (checkpoint_io_pending()) { checkpoint_->cancel_reason = SnapshotReason::Canceled; cutover_debt_ = false; return CancelResult::Pending; }
	try { dispose_checkpoint(SnapshotReason::Canceled); return CancelResult::Canceled; }
	catch (const std::exception& error) { fail(error.what()); throw; }
}

inline kronuz::journal::StorageResources Worker::checkpoint_floor(std::uint64_t application_cap) const {
	const std::uint64_t header = kronuz::journal::detail::artifact_header_size, bundle = checkpoint_detail::maximum_size(limits_);
	if (application_cap > std::numeric_limits<std::uint64_t>::max() - 2 * header - bundle) { return {std::numeric_limits<std::uint64_t>::max(), 2}; }
	return {2 * header + bundle + application_cap, 2};
}

inline Worker::Checkpoint::Checkpoint(kronuz::journal::ReplacementId id, Token identity, std::uint64_t cap, std::uint64_t bundle_capacity)
	: replacement(std::move(id)), token(identity), application_cap(cap), bundle_cap(bundle_capacity) {}

inline auto Worker::checkpoint(const CheckpointId& id) -> Checkpoint& {
	if (fenced()) { throw std::logic_error("worker fenced"); }
	if (id.owner_ != checkpoint_owner_ || !checkpoint_ || id.token_ != checkpoint_->token || !std::holds_alternative<Local>(checkpoint_->mode)) { throw std::invalid_argument("stale or foreign checkpoint identity"); }
	return *checkpoint_;
}

inline void Worker::dispose_checkpoint(SnapshotReason reason) {
	if (auto incoming = std::get_if<Incoming>(&checkpoint_->mode)) {
		if (snapshot_result_) { throw std::logic_error("snapshot result slot occupied"); }
		auto context = incoming->context; SnapshotId id(checkpoint_owner_, checkpoint_->token);
		store_.cancel_replacement(checkpoint_->replacement); checkpoint_.reset(); cutover_debt_ = false;
		snapshot_result_ = std::make_unique<SnapshotResult>(SnapshotResult{id, std::move(context), reason});
	} else { store_.cancel_replacement(checkpoint_->replacement); checkpoint_.reset(); cutover_debt_ = false; }
}

inline bool Worker::preparation_runnable() const noexcept {
	if (!checkpoint_ || checkpoint_->cancel_reason) { return false; }
	auto phase = checkpoint_->phase;
	if (phase == Phase::Reserved || phase == Phase::Completion || phase == Phase::AwaitVerifiedEOF || phase == Phase::AwaitSemantic || phase == Phase::Validated || phase == Phase::AwaitRejection) { return false; }
	if (phase == Phase::Application) { return checkpoint_->chunk.has_value(); }
	if (phase == Phase::Readback) { return !std::get<Incoming>(checkpoint_->mode).view; }
	if (phase == Phase::Cutover) { return !core_->busy() && output_.empty() && !application_ && !completion_ && !persist_ && pack_count_ == 0; }
	return true;
}

inline bool Worker::checkpoint_io_pending() const noexcept {
	return maintenance_io_ && checkpoint_ && maintenance_token_ == checkpoint_->token &&
		maintenance_kind_ >= MaintenanceKind::BeginApplication && maintenance_kind_ <= MaintenanceKind::Publish;
}

inline void Worker::start_maintenance_io(std::shared_ptr<kronuz::journal::IOOperation> job, MaintenanceKind kind) {
	if (!job || maintenance_io_ || io_job_) { throw std::logic_error("storage quantum already occupied"); }
	maintenance_kind_ = kind;
	maintenance_token_ = kind == MaintenanceKind::Reclaim ? 0 : kind >= MaintenanceKind::SourceOpen ? source_->token : checkpoint_->token;
	maintenance_io_ = std::move(job); io_dispatched_ = false;
}

inline void Worker::application_sealed(kronuz::journal::ArtifactDescriptor descriptor) {
	auto& operation = *checkpoint_; operation.application = descriptor;
	if (auto incoming = std::get_if<Incoming>(&operation.mode)) {
		const auto& expected = incoming->context.descriptor;
		if (descriptor.length != expected.application_bytes || descriptor.checksum != expected.application_crc32c) {
			cancel_snapshot(SnapshotId(checkpoint_owner_, operation.token), SnapshotReason::InvalidImage); return;
		}
		operation.phase = Phase::OpenVerification;
	} else if (from_capture_) {
		// A founding's bundle is the capture's state, which no Core step changes: encoded whole.
		operation.bundle = encode_checkpoint(from_capture_->state, capture_sequence, descriptor, limits_, snapshot_limits_ ? std::optional<std::uint32_t>{snapshot_limits_->application_format} : std::nullopt, scheduling_.retained);
		operation.phase = Phase::BeginBundle;
	} else { operation.phase = Phase::Cutover; cutover_debt_ = true; }
}

inline void Worker::finish_maintenance_io() {
	using namespace kronuz::journal;
	auto job = maintenance_io_; auto kind = maintenance_kind_; auto token = maintenance_token_;
	// Observe the original outcome even when its consumer canceled or became stale.
	if (kind == MaintenanceKind::Reclaim) { reclaimed_ |= std::static_pointer_cast<StoreReclaim>(job)->result().complete; }
	else if (kind == MaintenanceKind::Publish) { std::static_pointer_cast<StorePublication>(job)->result(); }
	else if (kind == MaintenanceKind::OpenVerification || kind == MaintenanceKind::SourceOpen) { std::static_pointer_cast<ArtifactOpen>(job)->result(); }
	else if (kind == MaintenanceKind::Readback || kind == MaintenanceKind::SourceVerify || kind == MaintenanceKind::SourceRead) { std::static_pointer_cast<ArtifactRead>(job)->result(); }
	else { std::static_pointer_cast<StoreArtifactOperation>(job)->result(); }
	maintenance_io_.reset(); io_dispatched_ = false;
	if (kind >= MaintenanceKind::SourceOpen) {
		if (source_ && source_->token == token && !closing_ && source_->phase != SourcePhase::Failed) {
			auto& source = *source_;
			if (kind == MaintenanceKind::SourceOpen) { source.verifier.emplace(std::static_pointer_cast<ArtifactOpen>(job)->take_verifier()); source.phase = SourcePhase::Verifying; }
			else if (kind == MaintenanceKind::SourceVerify) { source.verifier->finish_read_next(std::static_pointer_cast<ArtifactRead>(job)); source_progressed(); }
			else {
				auto bytes = std::static_pointer_cast<ArtifactRead>(job)->result(); auto slot = source.tail(); std::copy(bytes.begin(), bytes.end(), source.chunk(slot).begin());
				if (next_source_chunk_ == std::numeric_limits<Token>::max()) { throw std::length_error("source chunk identity exhausted"); }
				source.slots[slot] = {++next_source_chunk_, source.read, bytes.size(), false}; source.read += bytes.size(); ++source.ready;
			}
		}
	} else if (kind != MaintenanceKind::Reclaim && checkpoint_ && checkpoint_->token == token) {
		if (checkpoint_->cancel_reason) { dispose_checkpoint(*checkpoint_->cancel_reason); }
		else {
			auto& operation = *checkpoint_;
			switch (kind) {
			case MaintenanceKind::BeginApplication: operation.phase = Phase::Application; break;
			case MaintenanceKind::Application: if (operation.chunk->final) { operation.phase = Phase::SealApplication; } operation.chunk.reset(); break;
			case MaintenanceKind::SealApplication: application_sealed(std::static_pointer_cast<StoreArtifactOperation>(job)->descriptor()); break;
			case MaintenanceKind::OpenVerification: {
				auto& incoming = std::get<Incoming>(operation.mode); incoming.verifier.emplace(std::static_pointer_cast<ArtifactOpen>(job)->take_verifier()); operation.phase = operation.application_cap ? Phase::Readback : Phase::FinishVerification; break;
			}
			case MaintenanceKind::Readback: {
				auto& incoming = std::get<Incoming>(operation.mode); auto read = std::static_pointer_cast<ArtifactRead>(job); auto bytes = read->result(); operation.chunk.emplace(); auto& chunk = *operation.chunk;
				chunk.offset = incoming.verifier->offset(); chunk.length = incoming.verifier->finish_read_next(read); std::copy(bytes.begin(), bytes.end(), chunk.bytes.begin()); chunk.token = validation_token(); incoming.view = true; break;
			}
			case MaintenanceKind::BeginBundle: operation.phase = Phase::Bundle; break;
			case MaintenanceKind::Bundle: operation.offset += maintenance_bytes_; operation.bundle.clear(); if (!operation.encoder || operation.encoder->done()) { operation.phase = Phase::SealBundle; } break;
			case MaintenanceKind::SealBundle: operation.bundle.clear(); operation.encoder.reset(); operation.phase = Phase::Publish; break;
			case MaintenanceKind::Publish:
				if (from_capture_) { founded(); break; }
				if (completion_) { throw std::logic_error("checkpoint completion slot occupied"); }
				completion_ = Persisted{operation.persistence_token}; operation.phase = Phase::Completion; break;
			default: throw std::logic_error("unknown maintenance continuation");
			}
			advance_install();
		}
	}
	foreground_ = 0; timer_blocked_ = maintenance_owed_timer_; timer_due_ = true;
}

inline void Worker::maintenance() {
	capture_funding_pressure_ = false;
	auto owed_timer = timer_due_;
	for (unsigned attempt = 0; attempt < 3; ++attempt) {
		auto kind = maintenance_next_; maintenance_next_ = (maintenance_next_ + 1) % 3;
		if (kind == 0) { if (scheduling_.async_storage) { start_maintenance_io(store_.begin_reclaim(1), MaintenanceKind::Reclaim); } else { reclaimed_ |= store_.reclaim_step(scheduling_.scan_entries).complete; } break; }
		if (kind == 1 && preparation_runnable()) { prepare_one(); break; }
		if (kind == 2 && source_runnable()) { source_one(); break; }
	}
	if (maintenance_io_) { maintenance_owed_timer_ = owed_timer; return; }
	foreground_ = 0; // Cutover debt is independent of this fairness counter.
	timer_blocked_ = owed_timer; timer_due_ = true;
}

inline bool Worker::fund_capture(Checkpoint& operation, std::optional<RetainedUsage> usage) {
	if (!usage) { return true; } // Rejections require no capture funding.
	auto required = checkpoint_detail::encoded_bound(*usage);
	if (required <= operation.bundle_cap) { return true; }
	if (!store_.grow_replacement(operation.replacement, required)) {
		capture_funding_pressure_ = true; cutover_debt_ = false; return false;
	}
	operation.bundle_cap = required;
	return true;
}

inline bool Worker::prepare_step() {
	auto& operation = *checkpoint_;
	using kronuz::journal::ArtifactPart;
	switch (operation.phase) {
	case Phase::BeginApplication:
		if (scheduling_.async_storage) { start_maintenance_io(store_.begin_artifact_operation(operation.replacement, ArtifactPart::Application), MaintenanceKind::BeginApplication); return false; }
		store_.begin_artifact(operation.replacement, ArtifactPart::Application); operation.phase = Phase::Application; break;
	case Phase::Application: {
		auto& chunk = *operation.chunk;
		if (scheduling_.async_storage) { start_maintenance_io(store_.begin_write_chunk(operation.replacement, std::string_view(chunk.bytes.data(), chunk.length)), MaintenanceKind::Application); return false; }
		store_.write_chunk(operation.replacement, std::string_view(chunk.bytes.data(), chunk.length));
		if (chunk.final) { operation.phase = Phase::SealApplication; }
		operation.chunk.reset(); break;
	}
	case Phase::SealApplication:
		if (scheduling_.async_storage) { start_maintenance_io(store_.begin_finish_artifact(operation.replacement), MaintenanceKind::SealApplication); return false; }
		application_sealed(store_.finish_artifact(operation.replacement)); break;
	case Phase::OpenVerification: {
		auto& incoming = std::get<Incoming>(operation.mode);
		if (scheduling_.async_storage) { auto job = store_.begin_verification_open(operation.replacement, ArtifactPart::Application); if (job) { start_maintenance_io(*job, MaintenanceKind::OpenVerification); } return false; }
		incoming.verifier = store_.begin_artifact_verification(operation.replacement, ArtifactPart::Application);
		if (!incoming.verifier) { return false; }
		operation.phase = operation.application_cap ? Phase::Readback : Phase::FinishVerification; break;
	}
	case Phase::Readback: {
		auto& incoming = std::get<Incoming>(operation.mode);
		if (scheduling_.async_storage) { start_maintenance_io(incoming.verifier->begin_read_next(65536), MaintenanceKind::Readback); return false; }
		operation.chunk.emplace(); auto& chunk = *operation.chunk;
		chunk.offset = incoming.verifier->offset(); chunk.length = incoming.verifier->read_next(chunk.bytes); chunk.token = validation_token(); incoming.view = true; break;
	}
	case Phase::FinishVerification: {
		auto& incoming = std::get<Incoming>(operation.mode);
		incoming.reader.emplace(std::move(*incoming.verifier).finish()); incoming.verifier.reset(); operation.chunk.emplace();
		auto& chunk = *operation.chunk; chunk.offset = operation.application_cap; chunk.final = true; chunk.token = validation_token();
		incoming.view = true; operation.phase = Phase::AwaitVerifiedEOF; break;
	}
	case Phase::Cutover: {
		if (auto incoming = std::get_if<Incoming>(&operation.mode)) {
			auto context = incoming->context;
			InstallPrepared request{context.request, operation.token, context.authenticated_peer, context.leader_term,
				configuration_.cluster, configuration_.configuration, {context.descriptor.through, context.descriptor.term}, context.descriptor.membership};
			if (!fund_capture(operation, core_->capture_usage(request))) { return false; }
			cutover_debt_ = true;
			if (!incoming->cutover_permit || pack_count_) { throw std::logic_error("installation cutover lacks dedicated control permit"); }
			pack_[0] = std::move(incoming->cutover_permit); incoming->cutover_permit.reset(); pack_count_ = 1; pack_next_ = 0;
			ingest_capture(core_->step_capture(std::move(request)));
			break;
		}
		auto capture = *std::get<Local>(operation.mode).capture;
		LocalCheckpoint request{capture.request, operation.token, capture.through, capture.term, configuration_.cluster, configuration_.configuration, capture.epoch};
		if (!fund_capture(operation, core_->capture_usage(request))) { return false; }
		cutover_debt_ = true;
		ingest_capture(core_->step_capture(std::move(request)));
		if (fenced()) { break; }
		if (!core_->busy()) { store_.cancel_replacement(operation.replacement); checkpoint_.reset(); cutover_debt_ = false; }
		break;
	}
	case Phase::EncodeBundle:
		if (!operation.frozen) { throw std::logic_error("checkpoint lacks frozen capture"); }
		operation.encoder.emplace(std::move(*operation.frozen), operation.sequence, *operation.application, limits_, std::holds_alternative<Incoming>(operation.mode) ? std::optional<std::uint32_t>{std::get<Incoming>(operation.mode).context.descriptor.application_format} : (snapshot_limits_ ? std::optional<std::uint32_t>{snapshot_limits_->application_format} : std::nullopt), scheduling_.retained);
		operation.frozen.reset(); operation.phase = Phase::BeginBundle; break;
	case Phase::BeginBundle:
		if (scheduling_.async_storage) { start_maintenance_io(store_.begin_artifact_operation(operation.replacement, ArtifactPart::Bundle), MaintenanceKind::BeginBundle); return false; }
		store_.begin_artifact(operation.replacement, ArtifactPart::Bundle); operation.phase = Phase::Bundle; break;
	case Phase::Bundle: {
		if (from_capture_) {  // encoded whole at the application's seal, within one chunk
			if (operation.bundle.empty() || operation.bundle.size() > 65536) { throw std::logic_error("founding bundle not one chunk"); }
			maintenance_bytes_ = operation.bundle.size(); start_maintenance_io(store_.begin_write_chunk(operation.replacement, std::string_view(operation.bundle)), MaintenanceKind::Bundle); return false;
		}
		if (!operation.encoder || !operation.bundle.empty()) { throw std::logic_error("checkpoint encoding slot occupied"); }
		std::array<char, 65536> bytes{};
		auto count = operation.encoder->next(bytes, 256);
		if (!count) { throw std::logic_error("checkpoint encoder made no progress"); }
		operation.bundle.assign(bytes.data(), count);
		if (scheduling_.async_storage) { maintenance_bytes_ = count; start_maintenance_io(store_.begin_write_chunk(operation.replacement, std::string_view(operation.bundle)), MaintenanceKind::Bundle); return false; }
		store_.write_chunk(operation.replacement, std::string_view(operation.bundle)); operation.offset += count;
		operation.bundle.clear(); if (operation.encoder->done()) { operation.phase = Phase::SealBundle; }
		break;
	}
	case Phase::SealBundle:
		if (scheduling_.async_storage) { start_maintenance_io(store_.begin_finish_artifact(operation.replacement), MaintenanceKind::SealBundle); return false; }
		store_.finish_artifact(operation.replacement); operation.bundle.clear(); operation.encoder.reset(); operation.phase = Phase::Publish; break;
	case Phase::Publish:
		if (completion_) { throw std::logic_error("checkpoint completion slot occupied"); }
		if (scheduling_.async_storage) { start_maintenance_io(store_.begin_publication(operation.replacement, operation.sequence), MaintenanceKind::Publish); return false; }
		store_.publish(operation.replacement, operation.sequence); completion_ = Persisted{operation.persistence_token}; operation.phase = Phase::Completion; break;
	default: throw std::logic_error("checkpoint preparation phase not runnable");
	}
	return true;
}

}  // namespace kronuz::consensus

// Worker's incoming snapshots: the image's chunks, its validation, the install request and activation
#pragma once

#include "worker.h"

namespace kronuz::consensus {

inline std::optional<SnapshotId> Worker::reserve_snapshot(SnapshotContext context) {
	if (!snapshot_limits_) { throw std::invalid_argument("snapshot reception is disabled"); }
	validate_snapshot(context.descriptor, {configuration_.cluster, configuration_.configuration, snapshot_limits_->application_format, snapshot_limits_->application_bytes});
	if (!context.request || !context.transfer || !context.leader_term || context.descriptor.term > context.leader_term ||
		// Any authenticated incarnation of the group may lead it (D5), not only a founding voter.
		context.authenticated_peer == configuration_.local || context.authenticated_peer == 0 ||
		(core_ && context.leader_term < core_->term())) { throw std::invalid_argument("invalid snapshot sender context"); }
	if (!ready() || checkpoint_ || snapshot_result_) { return std::nullopt; }
	if (next_checkpoint_ == std::numeric_limits<Token>::max()) { throw std::length_error("snapshot identity exhausted"); }
	auto replacement = store_.reserve_replacement(context.descriptor.application_bytes, checkpoint_detail::maximum_size(limits_));
	if (!replacement) { return std::nullopt; }
	auto token = ++next_checkpoint_;
	try {
		checkpoint_ = std::make_unique<Checkpoint>(*replacement, token, context.descriptor.application_bytes, checkpoint_detail::maximum_size(limits_));
		checkpoint_->mode.emplace<Incoming>(std::move(context)); checkpoint_->phase = Phase::BeginApplication;
	} catch (...) { checkpoint_.reset(); store_.cancel_replacement(*replacement); throw; }
	return SnapshotId(checkpoint_owner_, token);
}

inline SnapshotOffer Worker::offer_snapshot_chunk(const SnapshotId& id, std::uint64_t offset, std::string_view bytes, bool final) {
	if (closing_) { return {SubmitResult::Busy, offset}; }
	auto& operation = snapshot(id);
	if (operation.cancel_reason) { return {SubmitResult::Busy, operation.offered_bytes}; }
	if ((operation.phase != Phase::BeginApplication && operation.phase != Phase::Application) || operation.final_offered) { throw std::invalid_argument("snapshot no longer accepts input"); }
	if (offset != operation.offered_bytes) { throw std::invalid_argument("snapshot input offset is not sequential"); }
	if (bytes.size() > 65536 || bytes.size() > operation.application_cap - offset) { throw std::length_error("snapshot chunk or image bound"); }
	if ((!final && bytes.empty()) || (final && offset + bytes.size() != operation.application_cap)) { throw std::invalid_argument("invalid snapshot final marker"); }
	if (operation.chunk) { return {SubmitResult::Busy, operation.offered_bytes}; }
	operation.chunk.emplace(); std::copy(bytes.begin(), bytes.end(), operation.chunk->bytes.begin());
	operation.chunk->length = bytes.size(); operation.chunk->final = final;
	operation.offered_bytes += bytes.size(); operation.final_offered = final;
	return {SubmitResult::Accepted, operation.offered_bytes};
}

inline std::optional<ValidationView> Worker::validation_chunk() const {
	if (closing_ || fenced() || !checkpoint_ || checkpoint_->cancel_reason) { return std::nullopt; }
	auto incoming = std::get_if<Incoming>(&checkpoint_->mode);
	if (!incoming || !incoming->view) { return std::nullopt; }
	const auto& chunk = *checkpoint_->chunk;
	return ValidationView{SnapshotId(checkpoint_owner_, checkpoint_->token), chunk.token, chunk.offset, std::span<const char>(chunk.bytes.data(), chunk.length), chunk.final};
}

inline ValidationAck Worker::consume_validation(const SnapshotId& id, Token token) {
	if (closing_) { return ValidationAck::NotReady; }
	if (fenced()) { return ValidationAck::Fenced; }
	auto operation = find_snapshot(id); if (!operation) { return ValidationAck::Stale; }
	if (operation->cancel_reason) { return ValidationAck::NotReady; }
	auto& incoming = std::get<Incoming>(operation->mode);
	if (!incoming.view || operation->chunk->token != token) { return ValidationAck::Stale; }
	incoming.view = false;
	if (operation->chunk->final) { incoming.eof = token; operation->phase = Phase::AwaitSemantic; }
	else if (incoming.verifier->offset() == operation->application_cap) { operation->phase = Phase::FinishVerification; }
	operation->chunk.reset(); return ValidationAck::Accepted;
}

inline ValidationAck Worker::validation_succeeded(const SnapshotId& id, Token eof) {
	if (closing_) { return ValidationAck::NotReady; }
	if (fenced()) { return ValidationAck::Fenced; }
	auto operation = find_snapshot(id); if (!operation) { return ValidationAck::Stale; }
	if (operation->cancel_reason) { return ValidationAck::NotReady; }
	auto& incoming = std::get<Incoming>(operation->mode);
	if (!incoming.eof || incoming.view) { return ValidationAck::NotReady; }
	if (incoming.eof != eof || operation->phase != Phase::AwaitSemantic) { return ValidationAck::Stale; }
	operation->phase = Phase::Validated; return ValidationAck::Accepted;
}

inline bool Worker::snapshot_validated(const SnapshotId& id) const noexcept {
	return !fenced() && checkpoint_ && id.owner_ == checkpoint_owner_ && id.token_ == checkpoint_->token &&
		std::holds_alternative<Incoming>(checkpoint_->mode) && !checkpoint_->cancel_reason && checkpoint_->phase == Phase::Validated;
}

inline std::optional<std::uint64_t> Worker::snapshot_position(const SnapshotId& id) const noexcept {
	if (fenced() || !checkpoint_ || id.owner_ != checkpoint_owner_ || id.token_ != checkpoint_->token || !std::holds_alternative<Incoming>(checkpoint_->mode)) { return std::nullopt; }
	return checkpoint_->moved;
}

inline bool Worker::snapshot_canceling(const SnapshotId& id) const noexcept {
	return checkpoint_ && id.owner_ == checkpoint_owner_ && id.token_ == checkpoint_->token && std::holds_alternative<Incoming>(checkpoint_->mode) && checkpoint_->cancel_reason.has_value();
}

inline std::optional<SnapshotContext> Worker::snapshot_context(const SnapshotId& id) const noexcept {
	if (fenced() || !checkpoint_ || id.owner_ != checkpoint_owner_ || id.token_ != checkpoint_->token) { return std::nullopt; }
	auto incoming = std::get_if<Incoming>(&checkpoint_->mode); return incoming ? std::optional<SnapshotContext>{incoming->context} : std::nullopt;
}

inline kronuz::journal::ArtifactReader* Worker::snapshot_image(const SnapshotId& id) {
	auto operation = fenced() ? nullptr : find_snapshot(id);
	auto incoming = operation && !operation->cancel_reason ? std::get_if<Incoming>(&operation->mode) : nullptr;
	return incoming && incoming->reader ? &*incoming->reader : nullptr;
}

inline std::optional<SnapshotResult> Worker::take_snapshot_result() {
	std::optional<SnapshotResult> result;
	if (snapshot_result_) { result.emplace(std::move(*snapshot_result_)); snapshot_result_.reset(); }
	return result;
}

inline SubmitResult Worker::request_install(const SnapshotId& id) {
	if (closing_) { return SubmitResult::Busy; }
	if (fenced()) { return SubmitResult::Fenced; }
	auto& operation = snapshot(id);
	if (operation.cancel_reason) { return SubmitResult::Busy; } auto& incoming = std::get<Incoming>(operation.mode);
	if (incoming.requested) { return SubmitResult::Accepted; }
	if (operation.phase != Phase::Validated) { return SubmitResult::Busy; }
	try {
		auto permit = store_.reserve_append(kronuz::journal::AdmissionClass::Control, storage_batch_size(true, false));
		if (!permit) { return SubmitResult::Pressure; }
		incoming.cutover_permit = std::move(permit); incoming.requested = true; operation.phase = Phase::Cutover; cutover_debt_ = true;
		return SubmitResult::Accepted;
	} catch (const std::exception& error) { fail(error.what()); return SubmitResult::Fenced; }
}

inline std::optional<SnapshotActivation> Worker::snapshot_activation() const {
	if (closing_ || fenced() || !checkpoint_ || delivered_ || application_ || activation_completion_) { return std::nullopt; }
	auto incoming = std::get_if<Incoming>(&checkpoint_->mode);
	if (!incoming || !incoming->activation) { return std::nullopt; }
	return SnapshotActivation{SnapshotId(checkpoint_owner_, checkpoint_->token), incoming->activation->token, incoming->context.descriptor};
}

inline ValidationAck Worker::snapshot_activated(const SnapshotId& id, Token token) {
	if (fenced()) { return ValidationAck::Fenced; }
	auto operation = find_snapshot(id); if (!operation) { return ValidationAck::Stale; }
	if (operation->cancel_reason) { return ValidationAck::NotReady; }
	auto& incoming = std::get<Incoming>(operation->mode);
	if (!incoming.activation) { return ValidationAck::NotReady; }
	if (incoming.activation->token != token) { return ValidationAck::Stale; }
	if (activation_completion_) { return ValidationAck::Stale; }
	if (!snapshot_activation()) { return ValidationAck::NotReady; }
	activation_completion_ = InstallActivated{token}; return ValidationAck::Accepted;
}

inline ValidationAck Worker::snapshot_activation_failed(const SnapshotId& id, Token token) {
	if (closing_) { return ValidationAck::NotReady; }
	if (fenced()) { return ValidationAck::Fenced; }
	auto operation = find_snapshot(id); if (!operation) { return ValidationAck::Stale; }
	if (operation->cancel_reason) { return ValidationAck::NotReady; }
	auto& incoming = std::get<Incoming>(operation->mode);
	if (!incoming.activation) { return ValidationAck::NotReady; }
	if (incoming.activation->token != token) { return ValidationAck::Stale; }
	fail("snapshot application activation failed"); return ValidationAck::Accepted;
}

inline auto Worker::find_snapshot(const SnapshotId& id) -> Checkpoint* {
	return checkpoint_ && id.owner_ == checkpoint_owner_ && id.token_ == checkpoint_->token && std::holds_alternative<Incoming>(checkpoint_->mode) ? checkpoint_.get() : nullptr;
}

inline auto Worker::snapshot(const SnapshotId& id) -> Checkpoint& {
	if (fenced()) { throw std::logic_error("worker fenced"); }
	auto operation = find_snapshot(id); if (!operation) { throw std::invalid_argument("stale or foreign snapshot identity"); } return *operation;
}

inline bool Worker::publication_started(Phase phase) {
	return phase == Phase::EncodeBundle || phase == Phase::BeginBundle || phase == Phase::Bundle || phase == Phase::SealBundle || phase == Phase::Publish || phase == Phase::Completion;
}

inline CancelResult Worker::cancel_snapshot(const SnapshotId& id, SnapshotReason reason) {
	auto operation = find_snapshot(id); if (!operation) { return CancelResult::Stale; }
	if (publication_started(operation->phase) || std::get<Incoming>(operation->mode).admitted) { return CancelResult::TooLate; }
	if (operation->cancel_reason) { return CancelResult::Pending; }
	if (checkpoint_io_pending()) { operation->cancel_reason = reason; cutover_debt_ = false; return CancelResult::Pending; }
	try { dispose_checkpoint(reason); return CancelResult::Canceled; }
	catch (const std::exception& error) { fail(error.what()); throw; }
}

inline Token Worker::validation_token() {
	if (next_validation_ == std::numeric_limits<Token>::max()) { throw std::overflow_error("validation identity exhausted"); }
	return ++next_validation_;
}

inline bool Worker::installation_waiting() const noexcept {
	if (!checkpoint_ || checkpoint_->phase != Phase::Completion) { return false; }
	auto incoming = std::get_if<Incoming>(&checkpoint_->mode); return incoming && incoming->activation.has_value();
}

inline void Worker::finish_snapshot(RequestId request, Token prepared, SnapshotReason reason, std::optional<InstallRejectReason> rejection) {
	if (!checkpoint_ || !std::holds_alternative<Incoming>(checkpoint_->mode) || checkpoint_->token != prepared || snapshot_result_) { throw std::logic_error("snapshot terminal correlation mismatch"); }
	auto context = std::get<Incoming>(checkpoint_->mode).context;
	if (reason == SnapshotReason::Installed) { published_ = Publication{{context.descriptor.through, context.descriptor.term}, context.descriptor.application_format, store_.frontier().generation}; }
	if (context.request != request) { throw std::logic_error("snapshot request correlation mismatch"); }
	SnapshotId id(checkpoint_owner_, prepared);
	if (reason != SnapshotReason::Installed) { store_.cancel_replacement(checkpoint_->replacement); }
	checkpoint_.reset(); cutover_debt_ = false; release_pack();
	snapshot_result_ = std::make_unique<SnapshotResult>(SnapshotResult{id, std::move(context), reason, rejection, core_->durable_hard_state().term});
}

}  // namespace kronuz::consensus

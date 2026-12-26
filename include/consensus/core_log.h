// Core's log: proposals and the staged batch, persistence and Persisted, and delivery to the application
#pragma once

#include "core.h"

namespace kronuz::consensus {

inline bool Core::takes(std::size_t bytes) const noexcept {
	if (install_ || proposals_in_flight() >= flow_.pipeline || staged_.size() + noop_deferred_ >= retained_.batch_entries) { return false; }
	if (busy() && (flow_.pipeline == 1 || proposal_refusal(bytes, staged_.size(), staged_bytes_))) { return false; }
	if (staged_.empty()) { return true; }
	const auto cap = std::min<std::uint64_t>({flow_.window_bytes, retained_.batch_bytes, flow_.frame_bytes ? flow_.frame_bytes : frame_floor});
	return staged_bytes_ <= cap && bytes <= cap - staged_bytes_;
}

inline std::size_t Core::log_offset(Index index) const {
	if (index <= base_index_ || index > last_index()) { throw std::out_of_range("log index outside retained suffix"); }
	return static_cast<std::size_t>(index - base_index_ - 1);
}

inline Token Core::token() {
	if (next_token_ == maximum) { throw std::overflow_error("consensus token space exhausted; restart required"); }
	return ++next_token_;
}

inline void Core::persist(StorageBatch batch, Actions deferred, Actions& output, bool elected) {
	if (busy()) { throw std::logic_error("overlapping persistence"); }
	const auto proposals = batch.log || role_ != Role::Leader ? 0 : take_staged(batch, deferred, output);
	if (!batch.hard && !batch.log) { return; }  // a flush whose proposals were all refused
	if (std::exchange(term_record_, false) && !batch.hard) { batch.hard = hard_; }
	auto id = token();
	pending_.emplace(Pending{id, hard_, std::move(deferred), elected, std::nullopt, proposals, batch.log ? batch.log->replace_from : 0});
	output.emplace_back(Persist{id, std::move(batch)});
}

inline std::size_t Core::take_staged(StorageBatch& batch, Actions& deferred, Actions& output) {
	std::vector<Entry> placed;
	std::size_t noops = 0;
	for (auto& proposal : staged_) {
		if (auto refused = proposal_refusal(proposal.command.size(), 0, 0)) { output.emplace_back(Reject{proposal.request, *refused}); continue; }
		// A lazy leader's NoOp goes ahead of its first accepted command, in the same batch.
		if (std::exchange(noop_deferred_, false)) {
			Entry noop{last_index() + 1, hard_.term, EntryKind::NoOp, {}}; entries_.push_back(noop); placed.push_back(std::move(noop)); noops = 1;
		}
		Entry entry{last_index() + 1, hard_.term, EntryKind::Command, std::move(proposal.command)};
		log_bytes_ += entry.payload.size(); entries_.push_back(entry); note_append(entry);
		deferred.emplace_back(ProposalPlaced{proposal.request, hard_.term, entry.index});
		placed.push_back(std::move(entry));
	}
	staged_.clear(); staged_bytes_ = 0;
	if (placed.empty()) { return 0; }
	if (hard_ != durable_) { batch.hard = hard_; }
	const Index first = placed.front().index; const std::size_t count = placed.size();
	batch.log = LogMutation{first, std::move(placed)};
	return count - noops;
}

inline void Core::drop_staged(RejectReason reason, Actions& output) {
	for (const auto& proposal : staged_) { output.emplace_back(Reject{proposal.request, reason}); }
	staged_.clear(); staged_bytes_ = 0;
}

inline void Core::handle(Persisted completion, Actions& output) {
	if (install_) {
		if (install_->published || completion.token != install_->token) { return; }
		auto& operation = *install_;
		if (operation.retain_suffix) {
			note_base(operation.boundary.index);
			if (base_membership_.members.empty() && operation.membership) { base_membership_ = *operation.membership; }
			auto count = static_cast<std::size_t>(operation.boundary.index - base_index_);
			log_bytes_ = entries_.suffix_bytes(count);
			entries_.erase_prefix(count);
		} else {
			entries_.clear(); log_bytes_ = 0; configs_.clear(); ++membership_version_;
			base_membership_ = operation.membership ? *operation.membership : fixed_membership(configuration_);
		}
		base_index_ = operation.boundary.index; base_term_ = operation.boundary.term;
		hard_ = durable_ = operation.hard; operation.published = true;
		output = std::move(operation.deferred);
		output.emplace_back(ActivateInstall{operation.token, operation.prepared, operation.boundary});
		return; // Application activation still owns the exclusive busy gate.
	}
	if (!pending_ || completion.token != pending_->token) { return; }
	auto completed = std::move(*pending_); pending_.reset(); durable_ = completed.hard;
	if (completed.checkpoint) {
		auto [through, term] = *completed.checkpoint;
		note_base(through);
		auto count = static_cast<std::size_t>(through - base_index_);
		log_bytes_ = entries_.suffix_bytes(count);
		entries_.erase_prefix(count);
		base_index_ = through; base_term_ = term;
	}
	output = std::move(completed.deferred);
	if (completed.elected) { become_leader(output); }
	if (!pending_) {
		advance_commit(output);
		if (!pending_) { deliver(output); ready_reads(output); drive(output, false); }
	}
}

inline void Core::handle(Applied completion, Actions& output) {
	if (completion.through <= applied_) { return; }
	if (completion.through != delivered_through_ || completion.through > durable_.commit_index) {
		fence("invalid application completion", output); return;
	}
	applied_ = completion.through; delivered_through_ = 0;
	if (!busy()) { deliver(output); }
	ready_reads(output);
}

inline void Core::handle(Propose proposal, Actions& output) {
	if (!takes(proposal.command.size())) {
		output.emplace_back(Reject{proposal.request, RejectReason::Busy});
		if (!busy()) { persist(StorageBatch{}, {}, output); }
		return;
	}
	if (auto refused = proposal_refusal(proposal.command.size(), staged_.size(), staged_bytes_)) { output.emplace_back(Reject{proposal.request, *refused}); return; }
	staged_bytes_ += proposal.command.size(); staged_.push_back(std::move(proposal));
	if (!busy()) { persist(StorageBatch{}, {}, output); }
}

inline std::optional<RejectReason> Core::proposal_refusal(std::size_t bytes, std::size_t entries, std::size_t bytes_before) const {
	if (!started_ || role_ != Role::Leader || witness_self()) { return RejectReason::NotLeader; }  // D9: a witness never proposes
	if (transfer_) { return RejectReason::Busy; }
	const auto& limits = limits_in_force();
	if (bytes > wire_limits().command_bytes) { return RejectReason::TooLarge; }
	if (last_index() - durable_.commit_index + entries >= limits.uncommitted_entries) { return RejectReason::Busy; }
	// A lowered retained-log limit blocks proposals until checkpoints bring usage under it.
	auto entry_cap = std::min(limits.log_entries, retained_.log_entries);
	auto byte_cap = std::min(limits.log_bytes, retained_.log_bytes);
	// A deferred NoOp takes its place ahead of the first command, as an elected one would have.
	const auto charged_entries = entries_.charged_entries() + entries + noop_deferred_, charged_bytes = entries_.charged_bytes() + bytes_before;
	if (last_index() + entries + noop_deferred_ >= maximum - 1 || limits.control_entries >= entry_cap || charged_entries >= entry_cap - limits.control_entries || charged_bytes > byte_cap || bytes > byte_cap - charged_bytes) {
		return RejectReason::LogFull;
	}
	return std::nullopt;
}

inline void Core::deliver(Actions& output) {
	if (busy() || delivered_through_ || reinstall_ || applied_ >= durable_.commit_index) { return; }
	std::vector<Entry> batch; std::size_t bytes = 0;
	for (Index index = applied_ + 1; index <= durable_.commit_index && batch.size() < limits_.rpc_entries; ++index) {
		const auto& entry = log_entry(index);
		if (!batch.empty() && (bytes > limits_.rpc_bytes || entry.payload.size() > limits_.rpc_bytes - bytes)) { break; }  // one historical entry may exceed the limit
		bytes += entry.payload.size(); batch.push_back(entry);
	}
	delivered_through_ = batch.back().index;
	output.emplace_back(Committed{applied_ + 1, std::move(batch)});
}

}  // namespace kronuz::consensus

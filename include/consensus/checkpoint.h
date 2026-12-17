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

#include "checkpoint_encoder.h"

namespace kronuz::consensus {
// RFTBCKP's family and versions read apart: another version is kronuz::journal::Unsupported,
// judged before anything else is read. Every release-1 version stays readable for the major.
inline constexpr kronuz::journal::Format checkpoint_format{"RFTBCKP", 1, 1, 3};
struct CheckpointBundle {
	std::uint64_t storage_sequence;
	kronuz::journal::ArtifactDescriptor application;
	RecoveredState state;
	std::optional<std::uint32_t> application_format{};
};
inline std::string encode_checkpoint(const RecoveredState& state, std::uint64_t storage_sequence,
	const kronuz::journal::ArtifactDescriptor& application, Limits limits = {}, std::optional<std::uint32_t> application_format = {}, RetainedStatePolicy retained = {}) {
	using namespace storage_detail;
	// Validate the typed state before producing storage bytes.
	auto maximum = checkpoint_detail::encoded_bound({retained.log_entries, retained.log_bytes});
	if (storage_sequence == 0) { throw Corruption("invalid checkpoint storage sequence"); }
	Recovery validator(state.configuration, limits, retained); auto payload_bytes = validator.validate_checkpoint_state(state);
	if (state.entries.size() > std::numeric_limits<std::uint32_t>::max()) { throw std::length_error("checkpoint entry count overflow"); }
	auto initialization = encode_initialization(state.configuration);
	for (const auto& entry : state.entries) {
		if (entry.payload.size() > std::numeric_limits<std::uint32_t>::max()) { throw std::length_error("checkpoint payload framing overflow"); }
	}
	auto encoded_size = std::size_t(application_format ? 96 : 92) + initialization.size() + state.entries.size() * 21 + payload_bytes;
	if (state.membership) { encoded_size += 8 + encode_membership(*state.membership).size(); }
	if (encoded_size > maximum) { throw std::length_error("checkpoint exceeds encoded bound"); }
	std::string result; result.reserve(encoded_size);
	IncrementalCheckpointEncoder encoder(BorrowedCheckpointState{&state}, storage_sequence, application, limits, application_format, retained);
	std::array<char, 65536> buffer{};
	while (!encoder.done()) {
		auto count = encoder.next(buffer);
		if (!count) { throw std::logic_error("checkpoint encoder made no progress"); }
		result.append(buffer.data(), count);
	}
	if (result.size() != encoded_size) { throw std::length_error("checkpoint exceeds encoded bound"); }
	return result;
}
inline std::string encode_checkpoint(const CheckpointBundle& bundle, Limits limits = {}, RetainedStatePolicy retained = {}) {
	return encode_checkpoint(bundle.state, bundle.storage_sequence, bundle.application, limits, bundle.application_format, retained);
}
// Decode only into unpublished state. The caller also verifies the enclosing
// journal frontier and the application artifact before activating either. Throws
// kronuz::journal::Unsupported for another RFTBCKP version, Corruption for damaged bytes.
inline CheckpointBundle decode_checkpoint(std::string_view bytes, const FixedConfiguration& expected, std::uint64_t covered_sequence,
	const kronuz::journal::ArtifactDescriptor& application, Limits limits = {}, RetainedStatePolicy retained = {}) {
	using namespace storage_detail;
	retained_detail::validate_policy(retained, limits);
	kronuz::journal::judge(checkpoint_format, bytes);
	if (bytes.size() > checkpoint_detail::encoded_bound({retained.log_entries, retained.log_bytes})) { throw Corruption("oversized checkpoint bundle"); }
	auto magic = get64(bytes);
	if (magic != checkpoint_detail::magic && magic != checkpoint_detail::magic_v2 && magic != checkpoint_detail::magic_v3) {
		throw Corruption("unsupported or oversized checkpoint bundle");
	}
	CheckpointBundle bundle;
	bool has_format = magic == checkpoint_detail::magic_v2;
	if (magic == checkpoint_detail::magic_v3) {
		auto flags = get32(bytes);
		if (flags > 1) { throw Corruption("checkpoint flags"); }
		has_format = flags & 1;
	}
	if (has_format) { bundle.application_format = get32(bytes); }
	bundle.storage_sequence = get64(bytes);
	bundle.application.identity = identity(bytes); bundle.application.length = get64(bytes); bundle.application.checksum = get32(bytes);
	if (bundle.storage_sequence == 0 || bundle.storage_sequence != covered_sequence || bundle.application != application) { throw Corruption("checkpoint dependency or storage sequence mismatch"); }
	auto length = get32(bytes); auto initialization = encode_initialization(expected);
	if (length != initialization.size() || length > bytes.size() || bytes.substr(0, length) != initialization) {
		throw Corruption("checkpoint fixed configuration mismatch");
	}
	bytes.remove_prefix(length); bundle.state.configuration = expected;
	if (magic == checkpoint_detail::magic_v3) {
		auto size = get32(bytes);
		if (size > bytes.size()) { throw Corruption("checkpoint membership exceeds bound"); }
		bundle.state.membership = decode_membership(bytes.substr(0, size));
		bytes.remove_prefix(size);
	}
	bundle.state.base_index = get64(bytes); bundle.state.base_term = get64(bytes); bundle.state.applied_index = bundle.state.base_index;
	bundle.state.hard.term = get64(bytes); auto vote = get64(bytes); if (vote) { bundle.state.hard.voted_for = vote; }
	bundle.state.hard.commit_index = get64(bytes); auto count = get32(bytes);
	if (count > retained.log_entries || count > bytes.size() / 21) { throw Corruption("checkpoint suffix count exceeds bound"); }
	Recovery validator(expected, limits, retained);
	validator.validate_checkpoint_metadata(bundle.state, count);
	retained_detail::Cursor cursor(bundle.state.base_index, bundle.state.base_term, bundle.state.hard.term, retained);
	bundle.state.entries.reserve(count);
	std::size_t payload = 0;
	for (std::uint32_t i = 0; i < count; ++i) {
		Entry entry; entry.index = get64(bytes); entry.term = get64(bytes);
		if (bytes.empty() || static_cast<unsigned char>(bytes[0]) > static_cast<unsigned char>(EntryKind::Configuration)) { throw Corruption("checkpoint entry kind invalid"); }
		entry.kind = static_cast<EntryKind>(bytes[0]); bytes.remove_prefix(1); auto size = get32(bytes);
		if (!retained_detail::payload_fits(entry.kind, size, retained.command_bytes) || payload > retained.log_bytes || size > retained.log_bytes - payload || size > bytes.size()) { throw Corruption("checkpoint payload exceeds bound"); }
		if (!cursor.accept(entry.index, entry.term, entry.kind, bytes.substr(0, size))) { throw Corruption("invalid consensus checkpoint suffix"); }
		entry.payload.assign(bytes.substr(0, size)); bytes.remove_prefix(size); payload += size;
		bundle.state.entries.push_back(std::move(entry));
	}
	end(bytes);
	return bundle;
}
} // namespace kronuz::consensus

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

#include "types.h"
#include "membership.h"
#include "journal/codec.h"
#include <algorithm>
#include <limits>

namespace kronuz::consensus {

// Portable application metadata. Ballots, local identities, storage sequences
// and retained suffixes belong to the receiver's local checkpoint bundle.
struct SnapshotDescriptor {
	Identity cluster{}, configuration{};
	std::uint32_t application_format = 0;
	Index through = 0;
	Term term = 0;
	std::uint64_t application_bytes = 0;
	std::uint32_t application_crc32c = 0;
	// The membership in force at `through` (Track C, D1); absent, the fixed voters (RFTSNP01).
	std::optional<Membership> membership{};
	bool operator==(const SnapshotDescriptor&) const = default;
};
struct SnapshotPolicy {
	Identity cluster{}, configuration{};
	std::uint32_t application_format = 0;
	std::uint64_t maximum_application_bytes = 0;
};
inline constexpr kronuz::journal::Format snapshot_format{"RFTSNP", 2, 1, 2};  // received only: a transfer's Begin
inline constexpr std::size_t snapshot_descriptor_bytes = 72;
// RFTSNP02 adds the membership, at most ceilings.members members with limits.
inline constexpr std::size_t maximum_snapshot_descriptor_bytes = snapshot_descriptor_bytes + 4 + 36 + 24 * ceilings.members + 80;

inline void validate_snapshot(const SnapshotDescriptor& descriptor, const SnapshotPolicy& policy) {
	if (descriptor.cluster != policy.cluster || descriptor.configuration != policy.configuration ||
		descriptor.application_format != policy.application_format || descriptor.through == 0 ||
		descriptor.through == std::numeric_limits<Index>::max() || descriptor.term == 0 ||
		descriptor.application_bytes > policy.maximum_application_bytes ||
		(descriptor.application_bytes == 0 && descriptor.application_crc32c != kronuz::journal::crc32c(""))) {
		throw kronuz::journal::Corruption("invalid portable snapshot descriptor");
	}
}
inline std::string encode_snapshot(const SnapshotDescriptor& descriptor, const SnapshotPolicy& policy) {
	validate_snapshot(descriptor, policy);
	std::string result; result.reserve(snapshot_descriptor_bytes); result.append(descriptor.membership ? "RFTSNP02" : "RFTSNP01", 8);
	result.append(descriptor.cluster.data(), descriptor.cluster.size());
	result.append(descriptor.configuration.data(), descriptor.configuration.size());
	kronuz::journal::put32(result, descriptor.application_format);
	kronuz::journal::put64(result, descriptor.through); kronuz::journal::put64(result, descriptor.term);
	kronuz::journal::put64(result, descriptor.application_bytes); kronuz::journal::put32(result, descriptor.application_crc32c);
	if (descriptor.membership) {
		auto bytes = encode_membership(*descriptor.membership);
		kronuz::journal::put32(result, static_cast<std::uint32_t>(bytes.size())); result += bytes;
	}
	return result;
}
// A received descriptor: another RFTSNP version, or an RFTM it carries, is Corruption naming it.
inline SnapshotDescriptor decode_snapshot(std::string_view bytes, const SnapshotPolicy& policy) {
	received("snapshot descriptor", [&] { return kronuz::journal::judge(snapshot_format, bytes); });
	const bool v2 = bytes.substr(0, 8) == "RFTSNP02";
	if ((!v2 && (bytes.size() != snapshot_descriptor_bytes || bytes.substr(0, 8) != "RFTSNP01")) ||
		(v2 && (bytes.size() < snapshot_descriptor_bytes + 4 || bytes.size() > maximum_snapshot_descriptor_bytes))) {
		throw kronuz::journal::Corruption("unsupported portable snapshot framing");
	}
	bytes.remove_prefix(8); SnapshotDescriptor result;
	std::copy_n(bytes.begin(), result.cluster.size(), result.cluster.begin()); bytes.remove_prefix(result.cluster.size());
	std::copy_n(bytes.begin(), result.configuration.size(), result.configuration.begin()); bytes.remove_prefix(result.configuration.size());
	result.application_format = kronuz::journal::get32(bytes);
	result.through = kronuz::journal::get64(bytes); result.term = kronuz::journal::get64(bytes);
	result.application_bytes = kronuz::journal::get64(bytes); result.application_crc32c = kronuz::journal::get32(bytes);
	if (v2) {
		auto size = kronuz::journal::get32(bytes);
		if (size != bytes.size()) { throw kronuz::journal::Corruption("snapshot membership length"); }
		result.membership = received("snapshot membership", [&] { return decode_membership(bytes); });
	}
	validate_snapshot(result, policy); return result;
}

} // namespace kronuz::consensus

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

#include "storage.h"
#include "membership.h"
#include "journal/admission.h"
#include <array>
#include <type_traits>

namespace kronuz::consensus {

struct AppendBudget {
	kronuz::journal::AdmissionClass kind = kronuz::journal::AdmissionClass::Control;
	std::size_t encoded_bytes = 0;
};
struct EventAdmissionPlan {
	std::array<AppendBudget, 3> appends{};
	std::size_t count = 0;
};

// Conservative continuation packs for the Tick-only campaign Core. Planning
// neither reserves storage nor changes protocol state. The worker rejects
// external completions and owns checkpoint capture through a separate API.
inline EventAdmissionPlan plan_event(const Event& event, bool busy, Limits limits = {}, RetainedStatePolicy retained = {}) {
	retained_detail::validate_policy(retained, limits);
	using kronuz::journal::AdmissionClass;
	EventAdmissionPlan plan;
	auto add = [&](AdmissionClass kind, std::size_t bytes) { plan.appends.at(plan.count++) = {kind, bytes}; };
	auto hard = storage_batch_size(true, false);
	auto noop = storage_batch_size(false, true, 1);
	std::visit([&](const auto& value) {
		using T = std::decay_t<decltype(value)>;
		if constexpr (std::is_same_v<T, Persisted> || std::is_same_v<T, LocalCheckpoint> ||
			std::is_same_v<T, Applied> || std::is_same_v<T, StorageFault> || std::is_same_v<T, Failed> ||
			std::is_same_v<T, InstallPrepared> || std::is_same_v<T, InstallActivated> || std::is_same_v<T, InstallActivationFailed> || std::is_same_v<T, SnapshotSourceReady> || std::is_same_v<T, SnapshotTransferFailed> || std::is_same_v<T, SnapshotProgress>) {
			throw std::invalid_argument("internal worker event cannot be submitted");
		} else if constexpr (std::is_same_v<T, Tick>) {
			if (!busy) { add(AdmissionClass::Control, hard); add(AdmissionClass::Control, noop); add(AdmissionClass::Control, hard); }
		} else if constexpr (std::is_same_v<T, Propose>) {
			if (value.command.size() > limits.command_bytes) { throw std::length_error("proposal exceeds admission bound"); }
			// The entry's batch reserves the hard state too: a reopen's first batch carries
			// the term record (docs/mechanisms/quiescence.md).
			if (!busy) {
				add(AdmissionClass::Normal, storage_batch_size(true, true, 1, value.command.size()));
				add(AdmissionClass::Control, hard);
			}
		} else if constexpr (std::is_same_v<T, Receive>) {
			if (!value.more.empty() && !std::holds_alternative<AppendRequest>(value.message)) { throw std::invalid_argument("only appends merge"); }
			std::visit([&](const auto& message) {
				using M = std::decay_t<decltype(message)>;
				if constexpr (std::is_same_v<M, AppendRequest>) {
					// Each request within the RPC bounds; merged ones (D15) persist as one batch.
					auto usage = retained_detail::receive_usage(value, retained);
					if (!usage) { throw std::length_error("merged RPC resource bound"); }
					const auto entries = usage->entries, total = usage->payload_bytes;
					bool command = false;
					auto admit = [&](const AppendRequest& request) {
						if (request.entries.size() > limits.rpc_entries) { throw std::length_error("RPC entry admission bound"); }
						std::size_t payload = 0;
						for (const auto& entry : request.entries) {
							if (!retained_detail::payload_fits(entry.kind, entry.payload.size(), limits.command_bytes) || payload > limits.rpc_bytes || entry.payload.size() > limits.rpc_bytes - payload ||
								(entry.kind != EntryKind::Command && entry.kind != EntryKind::Configuration && (entry.kind != EntryKind::NoOp || !entry.payload.empty()))) {
								throw std::length_error("RPC payload admission bound");
							}
							payload += entry.payload.size(); command |= entry.kind == EntryKind::Command;
						}
					};
					admit(message);
					for (const auto& more : value.more) { admit(more); }
					if (!busy) { add(command ? AdmissionClass::Normal : AdmissionClass::Control, storage_batch_size(true, true, entries, total)); }
				} else if constexpr (std::is_same_v<M, PreVoteResponse> || std::is_same_v<M, TimeoutNow>) {
					// A pre-vote quorum or a transfer starts a campaign, which a sole voter wins at
					// once (quorum 1): ballot, no-op, and commit continuation, as a Tick's.
					if (!busy) { add(AdmissionClass::Control, hard); add(AdmissionClass::Control, noop); add(AdmissionClass::Control, hard); }
				} else if constexpr (std::is_same_v<M, PreVoteRequest>) {
					// Answered without persistence.
				} else if constexpr (std::is_same_v<M, VoteResponse>) {
					if (!busy) { add(AdmissionClass::Control, noop); add(AdmissionClass::Control, hard); }
				} else if constexpr (std::is_same_v<M, VoteRequest> || std::is_same_v<M, AppendResponse> || std::is_same_v<M, SnapshotResponse> || std::is_same_v<M, Gone> ||
					std::is_same_v<M, InstallRequest> || std::is_same_v<M, InstallRequestResponse> || std::is_same_v<M, ReadIndexRequest> || std::is_same_v<M, ReadIndexResponse>) {
					if constexpr (std::is_same_v<M, SnapshotResponse>) { if (!valid_snapshot_response(message)) { throw std::invalid_argument("invalid snapshot response"); } }
					if (!busy) { add(AdmissionClass::Control, hard); }
				} else {
					static_assert(std::is_same_v<M, void>, "new consensus message requires an admission plan");
				}
			}, value.message);
		} else if constexpr (std::is_same_v<T, ChangeMembership>) {
			if (!busy) {
				add(AdmissionClass::Control, storage_batch_size(true, true, 1, encode_membership(value.next).size()));
				add(AdmissionClass::Control, hard);
			}
		} else if constexpr (std::is_same_v<T, AppendNoOp>) {
			// A lazy leader's deferred NoOp, then its commit continuation.
			if (!busy) { add(AdmissionClass::Control, noop); add(AdmissionClass::Control, hard); }
		} else if constexpr (std::is_same_v<T, Start> || std::is_same_v<T, Read> || std::is_same_v<T, Repair> || std::is_same_v<T, TransferLeadership> || std::is_same_v<T, PeerLimits> ||
			std::is_same_v<T, Wake> || std::is_same_v<T, LeaderGone> || std::is_same_v<T, RequestInstall>) {
			// These events emit no persistence action.
		} else {
			static_assert(std::is_same_v<T, void>, "new consensus event requires an admission plan");
		}
	}, event);
	return plan;
}

} // namespace kronuz::consensus

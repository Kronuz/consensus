// Core's receipt of frames: their validation, the term rule, and a follower's appends: checked, staged and answered
#pragma once

#include "core.h"

namespace kronuz::consensus {

inline bool Core::valid_entry(const Entry& entry) const {
	if (entry.index == 0 || entry.index == maximum || entry.term == 0) { return false; }
	try { return retained_detail::payload_valid(entry.kind, entry.payload, retained_.command_bytes); }
	catch (const kronuz::journal::Unsupported&) { return false; }
}

inline void Core::respond(NodeId leader, const AppendRequest& request, AppendResponse response, const StorageBatch& batch, Actions& output, Actions* now) {
	response.start = request.start;
	const bool first = record_answer(request);
	if (now) {
		const Index durable = batch.log ? batch.log->replace_from - 1 : last_index();
		if (!response.success || response.matched <= durable) { now->emplace_back(Send{leader, std::move(response)}); return; }
		if (first) { now->emplace_back(Send{leader, AppendResponse{response.term, response.rpc, true, durable, durable + 1, response.read_probe, std::nullopt, response.start}}); }
	}
	output.emplace_back(Send{leader, std::move(response)});
}

inline void Core::handle(Receive receive, Actions& output) {
	if (held_) { now_ = std::max(now_, receive.at); }  // without leases only a Tick moves the clock
	// Any authenticated incarnation of the group (D5): a follower can lag the membership
	// that made its sender leader; terms and the log comparison decide.
	if (!started_ || busy() || receive.authenticated_peer == configuration_.local || receive.authenticated_peer == 0) { return; }
	if (!retained_detail::receive_usage(receive, retained_)) { return; }
	if (!std::visit([&](const auto& message) { return valid(message); }, receive.message)) { return; }
	// A pre-vote request names the term its sender would campaign at: answered without
	// changing this node's term or ballot (Track C, D7).
	if (auto request = std::get_if<PreVoteRequest>(&receive.message)) { answer_prevote(receive.authenticated_peer, *request, output); return; }
	// Gone ends its sender's leadership in its own term only, as LeaderGone; it never raises a term.
	if (auto gone = std::get_if<Gone>(&receive.message)) {
		if (role_ == Role::Follower && leader_ == receive.authenticated_peer && gone->term == hard_.term) { leader_lost(output); }
		return;
	}
	// The leader-contact guard: a voter that heard from a current leader within
	// election_min ignores a vote request unless it comes from a leadership transfer.
	if (auto request = std::get_if<VoteRequest>(&receive.message); request && !request->transfer && heard_from_leader()) { return; }
	auto incoming_term = std::visit([](const auto& message) { return message.term; }, receive.message);
	bool changed = incoming_term > hard_.term;
	Actions deferred;
	if (changed) {
		hard_.term = incoming_term; hard_.voted_for.reset(); follower(0, deferred);
	}
	StorageBatch batch;
	const bool append = std::holds_alternative<AppendRequest>(receive.message);
	// Read leases: in a durable term an append's answer goes at once for what the durable log
	// holds; the rest of it after the persistence (read-lease.md, "The lease step").
	Actions answers, *now = held_ && !changed && hard_.term == durable_.term ? &answers : nullptr;
	if (append) { receive_append(receive.authenticated_peer, std::move(std::get<AppendRequest>(receive.message)), batch, deferred, now); }
	else { std::visit([&](auto&& message) { receive_message(receive.authenticated_peer, std::move(message), batch, deferred); }, std::move(receive.message)); }
	// D15: merged appends from the same leader, staged into the same batch.
	for (auto& more : receive.more) {
		if (!append || !valid(more) || more.term != hard_.term) { break; }
		receive_append(receive.authenticated_peer, std::move(more), batch, deferred, now);
	}
	if (changed || hard_ != durable_) { batch.hard = hard_; }
	if (batch.hard || batch.log) { persist(std::move(batch), std::move(deferred), output); }
	else { output = std::move(deferred); }
	for (auto& answer : answers) { output.push_back(std::move(answer)); }
	if (!pending_) {
		advance_commit(output);
		if (!pending_) { deliver(output); ready_reads(output); }
	}
	if (prevote_ && prevotes_.size() >= quorum() && role_ != Role::Leader && !busy()) { campaign(output); }
	if (std::exchange(timed_out_, false) && role_ == Role::Follower && !busy()) { campaign(output, true); }
}

inline bool Core::valid(const InstallRequest& request) const {
	return request.term > 0 && request.request > 0 && request.base.index < maximum && request.base.term <= request.term && ((request.base.index == 0) == (request.base.term == 0));
}

inline bool Core::valid(const ReadIndexResponse& response) const {
	return response.term > 0 && response.start > 0 && response.token > 0 && static_cast<unsigned>(response.result) <= static_cast<unsigned>(ReadIndexReply::NotLeader) &&
		(response.result == ReadIndexReply::Ready) == (response.index > 0) && response.index < maximum;
}

inline bool Core::valid(const InstallRequestResponse& response) const {
	return response.term > 0 && response.request > 0 && static_cast<unsigned>(response.result) <= static_cast<unsigned>(InstallRequestReply::NotMember);
}

inline bool Core::valid(const AppendResponse& response) const {
	return response.rpc != 0 && response.matched < maximum && response.next_hint > 0 &&
		(!response.compacted || (!response.success && response.compacted->index > 0 && response.compacted->index < maximum &&
			response.compacted->term > 0 && response.compacted->term <= response.term && response.next_hint == response.compacted->index + 1));
}

inline bool Core::valid(const AppendRequest& request) const {
	if (request.term == 0 || request.rpc == 0 || request.previous >= maximum || request.previous_term > request.term ||
		((request.previous == 0) != (request.previous_term == 0)) || request.entries.size() > retained_.batch_entries ||
		request.entries.size() >= maximum - request.previous) { return false; }
	Index index = request.previous; Term term = request.previous_term; std::size_t bytes = 0;
	for (const auto& entry : request.entries) {
		if (!valid_entry(entry) || entry.index != ++index || entry.term < term || entry.term > request.term ||
			entry.payload.size() > retained_.batch_bytes - bytes) { return false; }
		bytes += entry.payload.size(); term = entry.term;
	}
	return true;
}

inline void Core::receive_append(NodeId source, AppendRequest request, StorageBatch& batch, Actions& output, Actions* now) {
	if (request.term < hard_.term) {
		output.emplace_back(Send{source, AppendResponse{hard_.term, request.rpc, false, 0, last_index() + 1, request.read_probe, std::nullopt, request.start}}); return;
	}
	follower(source, output); leader_contact_ = now_;
	if (held_) { take_grant(request); }  // before this frame's own answer joins the ring
	acknowledge_at_ = std::max(acknowledge_at_, deadline(timing_.heartbeat));  // re-acknowledged after a silent interval
	if (base_index_ && (request.previous < base_index_ || (request.previous == base_index_ && request.previous_term != base_term_))) {
		respond(source, request, AppendResponse{hard_.term, request.rpc, false, 0, base_index_ + 1, request.read_probe, LogBoundary{base_index_, base_term_}}, batch, output, now); return;
	}
	if (request.previous > last_index() || log_term(request.previous) != request.previous_term) {
		auto hint = request.previous < base_index_ ? base_index_ + 1 : (request.previous > last_index() ? last_index() + 1 : request.previous);
		respond(source, request, AppendResponse{hard_.term, request.rpc, false, 0, hint, request.read_probe}, batch, output, now); return;
	}
	for (const auto& entry : request.entries) {
		if (entry.index <= last_index() && log_entry(entry.index).term == entry.term && log_entry(entry.index) != entry) {
			throw std::runtime_error("same-index same-term content conflict");
		}
	}
	std::size_t first = 0;
	while (first < request.entries.size() && request.entries[first].index <= last_index() &&
		log_entry(request.entries[first].index) == request.entries[first]) { ++first; }
	if (first < request.entries.size()) {
		auto replace_from = request.entries[first].index;
		if (replace_from <= hard_.commit_index) {
			// Honest peers can never conflict with committed state. Fail closed.
			throw std::runtime_error("conflict with committed log prefix");
		}
		auto retained_bytes = log_bytes_ - entries_.suffix_bytes(static_cast<std::size_t>(replace_from - base_index_ - 1));
		auto additional = request.entries.size() - first;
		// R16: each entry against the limits in force at its position; retention against
		// the wider of those before and after the request's configurations.
		Limits running = limits_at(replace_from), widest = running;
		for (std::size_t i = first; i < request.entries.size(); ++i) {
			const auto& entry = request.entries[i];
			if (!fits(entry, running)) {
				respond(source, request, AppendResponse{hard_.term, request.rpc, false, 0, replace_from, request.read_probe}, batch, output, now); return;
			}
			if (entry.kind == EntryKind::Configuration) {
				if (auto m = decode_membership(entry.payload); m.limits) { running = *m.limits; }
				widest.log_entries = std::max(widest.log_entries, running.log_entries); widest.log_bytes = std::max(widest.log_bytes, running.log_bytes);
			}
		}
		widest.log_entries = std::min(widest.log_entries, retained_.log_entries);
		widest.log_bytes = std::min(widest.log_bytes, retained_.log_bytes);
		if (replace_from - base_index_ - 1 > widest.log_entries || additional > widest.log_entries - (replace_from - base_index_ - 1)) {
			respond(source, request, AppendResponse{hard_.term, request.rpc, false, 0, replace_from, request.read_probe}, batch, output, now); return;
		}
		for (std::size_t i = first; i < request.entries.size(); ++i) {
			if (retained_bytes > widest.log_bytes || request.entries[i].payload.size() > widest.log_bytes - retained_bytes) {
				respond(source, request, AppendResponse{hard_.term, request.rpc, false, 0, replace_from, request.read_probe}, batch, output, now); return;
			}
			retained_bytes += request.entries[i].payload.size();
		}
		std::size_t incoming_bytes = 0;
		for (std::size_t i = first; i < request.entries.size(); ++i) { incoming_bytes += request.entries[i].payload.size(); }
		// Overflow-free charged bounds include one reserved replacement RPC.
		if (entries_.charged_entries() > retained_.log_entries || additional > retained_.batch_entries ||
			entries_.charged_bytes() > retained_.log_bytes || incoming_bytes > retained_.batch_bytes) {
			respond(source, request, AppendResponse{hard_.term, request.rpc, false, 0, replace_from, request.read_probe}, batch, output, now); return;
		}
		std::vector<Entry> suffix(request.entries.begin() + static_cast<std::ptrdiff_t>(first), request.entries.end());
		entries_.resize(static_cast<std::size_t>(replace_from - base_index_ - 1)); note_truncate(replace_from);
		for (const auto& entry : suffix) { entries_.push_back(entry); note_append(entry); } log_bytes_ = retained_bytes;
		stage(batch, replace_from, std::move(suffix));
	}
	auto verified = request.previous + request.entries.size();
	// The current leader's report, within what this witness verified and the leader
	// committed; a later leader may report less, and the bound follows it down.
	witness_bound_ = std::min({request.data_matched, verified, request.commit});
	hard_.commit_index = std::max(hard_.commit_index, std::min(request.commit, verified));
	// Quiescence: the leader's commit covers this whole log, so its next frame may be long off.
	// That commit puts the log's membership in force, persisted with this frame or not; never
	// under a leader whose removal is in force or pending, which steps down unheard.
	const auto& in_force = membership();
	resting_ = timing_.quiesce && request.commit >= verified && verified == last_index() &&
		votes_in(in_force, source) && in_force.leaving != source && !reinstall_ && forwarded_.empty();
	respond(source, request, AppendResponse{hard_.term, request.rpc, true, verified, verified + 1, request.read_probe}, batch, output, now);
}

inline void Core::stage(StorageBatch& batch, Index replace_from, std::vector<Entry> suffix) {
	if (!batch.log || replace_from <= batch.log->replace_from) {
		batch.log = LogMutation{replace_from, std::move(suffix)};
		return;
	}
	auto& log = *batch.log;
	const auto keep = static_cast<std::size_t>(replace_from - log.replace_from);
	if (keep > log.entries.size()) { throw std::logic_error("staged appends must be contiguous"); }
	log.entries.resize(keep);
	for (auto& e : suffix) { log.entries.push_back(std::move(e)); }
}

}  // namespace kronuz::consensus

// Core's reads: a leader's ReadIndex, confirmed by probes, and a follower's reads at its leader (docs/mechanisms/follower-read.md)
#pragma once

#include "core.h"

namespace kronuz::consensus {

inline Token Core::needed_probe(NodeId peer) const {
	Token newest = 0;
	for (const auto& read : reads_) {
		if (acknowledged(read) < quorum() && !read.acknowledgements.contains(peer) && is_voter(peer)) { newest = read.probe; }
	}
	return newest;
}

inline std::size_t Core::acknowledged(const PendingRead& read) const {
	return std::size_t(std::count_if(read.acknowledgements.begin(), read.acknowledgements.end(), [&](NodeId id) { return is_voter(id); }));
}

inline void Core::refuse(const PendingRead& read, ReadIndexReply reason, Actions& output) {
	if (read.from) { output.emplace_back(Send{read.from, ReadIndexResponse{hard_.term, read.start, read.token, reason, 0}}); return; }
	output.emplace_back(Reject{read.request, reason == ReadIndexReply::Busy ? RejectReason::Busy : reason == ReadIndexReply::NotReady ? RejectReason::NotReady : RejectReason::NotLeader});
}

inline void Core::handle(Read read, Actions& output) {
	if (busy()) { output.emplace_back(Reject{read.request, RejectReason::Busy}); return; }
	if (!started_ || witness_self()) { output.emplace_back(Reject{read.request, RejectReason::NotLeader}); return; }
	if (role_ != Role::Leader) { forward(read, output); return; }
	for (const auto& pending : reads_) {
		if (!pending.from && pending.request == read.request) { output.emplace_back(Reject{read.request, RejectReason::DuplicateRequest}); return; }
	}
	admit_read(PendingRead{read.request, 0, hard_.term, durable_.commit_index, {configuration_.local}}, output);
}

inline void Core::admit_read(PendingRead read, Actions& output) {
	if (!reads_at_commit()) { refuse(read, ReadIndexReply::NotReady, output); return; }
	if (reads_.size() >= limits_in_force().reads) { refuse(read, ReadIndexReply::Busy, output); return; }
	read.probe = token();
	reads_.push_back(std::move(read));  // counted while a voter
	// Preserve data/probe correlation. Later reads queue behind the oldest
	// pending probe; each quorum observation must follow its admission.
	// A read admitted while persisting (a lease step) sends its probe at the next drive.
	for (auto& [id, peer] : peers_) {
		auto needed = needed_probe(id);
		if (!busy() && peer.flights.empty() && needed) { replicate(id, peer, output, needed); }
	}
	ready_reads(output);
}

inline bool Core::reads_at_commit() const {
	const auto commit = durable_.commit_index;
	if (commit != 0 && log_term(commit) == hard_.term) { return true; }
	return noop_deferred_ && commit == last_index();
}

inline void Core::forward(const Read& read, Actions& output) {
	if (role_ != Role::Follower || !leader_ || !start_) { output.emplace_back(Reject{read.request, RejectReason::NotLeader}); return; }
	for (const auto& pending : forwarded_) {
		if (pending.request == read.request) { output.emplace_back(Reject{read.request, RejectReason::DuplicateRequest}); return; }
	}
	if (forwarded_.size() >= limits_in_force().reads) { output.emplace_back(Reject{read.request, RejectReason::Busy}); return; }
	if (resting_) { wake(output); }
	forwarded_.push_back(ForwardedRead{read.request, token(), hard_.term, leader_, now_});
	output.emplace_back(Send{leader_, ReadIndexRequest{hard_.term, start_, forwarded_.back().token}});
}

inline std::uint64_t Core::forwarded_deadline() const {
	auto at = maximum;
	for (const auto& read : forwarded_) { at = std::min(at, read.sent > maximum - timing_.election_max ? maximum : read.sent + timing_.election_max); }
	return at;
}

inline void Core::expire_reads(Actions& output) {
	std::erase_if(forwarded_, [&](const ForwardedRead& read) {
		if (now_ - read.sent < timing_.election_max) { return false; }
		output.emplace_back(Reject{read.request, RejectReason::NotLeader}); return true;
	});
}

inline void Core::receive_message(NodeId source, ReadIndexRequest request, StorageBatch&, Actions& output) {
	PendingRead read{0, 0, hard_.term, durable_.commit_index, {configuration_.local}, source, request.start, request.token};
	if (role_ != Role::Leader || request.term != hard_.term || witness_self()) { refuse(read, ReadIndexReply::NotLeader, output); return; }
	for (const auto& pending : reads_) {
		if (pending.from == source && pending.start == request.start && pending.token == request.token) { return; }
	}
	admit_read(std::move(read), output);
}

inline void Core::receive_message(NodeId source, ReadIndexResponse response, StorageBatch&, Actions& output) {
	if (response.start != start_ || role_ != Role::Follower) { return; }
	auto read = std::find_if(forwarded_.begin(), forwarded_.end(), [&](const ForwardedRead& r) { return r.token == response.token; });
	if (read == forwarded_.end() || read->index || source != read->leader || response.term != read->term || hard_.term != read->term || leader_ != read->leader) { return; }
	switch (response.result) {
	case ReadIndexReply::Ready: read->index = response.index; return;  // ready_reads completes it once applied
	case ReadIndexReply::NotReady: output.emplace_back(Reject{read->request, RejectReason::NotReady}); break;
	case ReadIndexReply::Busy: output.emplace_back(Reject{read->request, RejectReason::Busy}); break;
	case ReadIndexReply::NotLeader: output.emplace_back(Reject{read->request, RejectReason::NotLeader}); break;
	}
	forwarded_.erase(read);
}

inline void Core::acknowledge_read(NodeId source, Token probe) {
	if (!probe) { return; }
	for (auto& read : reads_) { if (read.probe <= probe && read.term == hard_.term) { read.acknowledgements.insert(source); } }
}

inline void Core::ready_reads(Actions& output) {
	if (install_) { return; }
	if (role_ != Role::Leader) {
		std::erase_if(forwarded_, [&](const ForwardedRead& read) {
			if (!read.index || applied_ < read.index) { return false; }
			output.emplace_back(ReadReady{read.request, read.index}); return true;
		});
		return;
	}
	for (auto read = reads_.begin(); read != reads_.end();) {
		if (read->term != hard_.term || acknowledged(*read) < quorum()) { ++read; }
		else if (read->from) { output.emplace_back(Send{read->from, ReadIndexResponse{hard_.term, read->start, read->token, ReadIndexReply::Ready, read->index}}); read = reads_.erase(read); }
		else if (applied_ >= read->index) { output.emplace_back(ReadReady{read->request, read->index}); read = reads_.erase(read); }
		else { ++read; }
	}
}

}  // namespace kronuz::consensus

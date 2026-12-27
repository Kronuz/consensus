// Core's protocol cases: persistence barriers, pre-votes and CheckQuorum, replication, reads, and late and stale answers
#include "consensus_test_support.h"

using namespace consensus_test_detail;

void persistence_barriers() {
	TestCore core(config(1), empty(1)); core.step(Start{});
	auto election = campaign(core, Tick{100, 100}); auto persist = find<Persist>(election);
	check(persist && election.size() == 1 && !find<Send>(election), "term and self-vote persistence precedes election requests");
	if (!persist) { return; }
	auto token = persist->token;
	check(core.step(Persisted{token + 1}).empty() && core.busy(), "wrong persistence token cannot release election");
	check(find<Reject>(core.step(Propose{1, "busy"})), "proposal while persisting is rejected");
	check(core.step(Receive{2, VoteResponse{1, true}}).empty(), "retryable peer message may be dropped while persisting");
	auto requests = core.step(Persisted{token});
	check(find<Send>(requests) && core.durable_hard_state().voted_for == 1, "matching durable completion releases election requests");
	check(core.step(Persisted{token}).empty(), "duplicate completion has no effect");
	auto leader = core.step(Receive{2, VoteResponse{1, true}}); auto noop = find<Persist>(leader);
	check(noop && noop->batch.log && noop->batch.log->entries.front().kind == EntryKind::NoOp && !find<Send>(leader), "current-term no-op persists before replication");
	if (!noop) { return; }
	auto failure = core.step(Failed{FailureSource::Storage, noop->token, "disk full"});
	check(core.role() == Role::Fenced && find<Fenced>(failure), "failed no-op persistence fences consensus");
	check(core.step(Tick{500, 100}).empty(), "fenced node cannot campaign or acknowledge traffic");

	TestCore follower(config(2), empty(2)); follower.step(Start{});
	auto grant = follower.step(Receive{1, VoteRequest{3, 0, 0}}); auto ballot = find<Persist>(grant);
	check(ballot && !find<Send>(grant), "higher term and granted ballot persist before response");
	if (ballot) {
		auto response = follower.step(Persisted{ballot->token});
		check(find<Send>(response) && follower.durable_hard_state().term == 3, "durable vote response is released");
	}
	auto second_vote = follower.step(Receive{3, VoteRequest{3, 0, 0}}); auto denial = find<Send>(second_vote);
	check(denial && !std::get<VoteResponse>(denial->message).granted, "second same-term vote is denied");
	// The core admits any incarnation the transport authenticated (Track C, D5); a follower
	// that heard from its leader within election_min ignores a stranger's vote request (D7).
	follower.step(Receive{1, AppendRequest{3, 50, 0, 0, 0, 0, {}}});
	check(follower.step(Receive{99, VoteRequest{10, 0, 0}}).empty() && follower.term() == 3, "a follower in contact with its leader ignores a stranger's vote request");
}

void delayed_completions_do_not_campaign() {
	TestCore candidate(config(1), empty(1)); candidate.step(Start{});
	auto election = campaign(candidate, Tick{100, 100}); auto ballot = find<Persist>(election);
	if (!ballot) { check(false, "delayed candidate has an election ballot"); return; }
	candidate.step(Tick{1000, 100}); auto completed = candidate.step(Persisted{ballot->token});
	check(candidate.term() == 1 && !candidate.busy() && !find<Persist>(completed) && find<Send>(completed), "delayed candidate completion releases votes without another campaign");
	auto next = campaign(candidate, Tick{1000, 100});  // the tick starts a pre-vote; its quorum, the campaign
	check(find<Persist>(next) && candidate.term() == 2, "separately admitted tick at the same time may start the next campaign");
	TestCore follower(config(2), empty(2)); follower.step(Start{});
	auto voted = follower.step(Receive{1, VoteRequest{3, 0, 0}}); auto vote = find<Persist>(voted);
	if (!vote) { check(false, "delayed follower has a durable vote transition"); return; }
	follower.step(Tick{1000, 100}); auto response = follower.step(Persisted{vote->token});
	check(follower.term() == 3 && follower.role() == Role::Follower && !find<Persist>(response) && find<Send>(response), "delayed follower completion cannot opportunistically campaign");
	check(find<Persist>(campaign(follower, Tick{1000, 100})) && follower.term() == 4, "next admitted tick campaigns after delayed follower persistence");
	TestCore single(config(1, 1), empty(1, 1)); single.step(Start{});
	auto actions = single.step(Tick{100, 100}); unsigned completions = 0;
	while (auto persist = find<Persist>(actions)) {
		if (++completions > 4) { check(false, "single-voter continuation chain is bounded"); return; }
		auto token = persist->token; single.step(Tick{1000 + completions * 1000, 100}); actions = single.step(Persisted{token});
	}
	check(completions == 1 && single.role() == Role::Leader && single.noop_deferred(), "slow single-voter ballot finishes its lazy election without an extra tick (lazy-noop.md)");
	actions = single.step(AppendNoOp{98});
	while (auto persist = find<Persist>(actions)) {
		if (++completions > 4) { check(false, "single-voter continuation chain is bounded"); return; }
		auto token = persist->token; single.step(Tick{1000 + completions * 1000, 100}); actions = single.step(Persisted{token});
	}
	check(completions == 3 && single.committed() == 1 && find<Committed>(actions), "its requested no-op and commit finish without an extra tick");
	single.step(Applied{1});
	check(find<ReadReady>(single.step(Read{99})), "application delivery and fresh single-voter reads still complete immediately");
	TestCore leader(config(1), empty(1)); leader.step(Start{});
	auto initial = campaign(leader, Tick{100, 100}); leader.step(Persisted{find<Persist>(initial)->token});
	auto elected = leader.step(Receive{2, VoteResponse{1, true}}); auto noop = find<Persist>(elected);
	leader.step(Tick{250, 100}); auto replication = leader.step(Persisted{noop->token});  // slow, within CheckQuorum's window
	check(find<Send>(replication) && leader.role() == Role::Leader, "leader replication still drives immediately after slow no-op persistence");
}

void prevote_guard_checkquorum() {
	// A pre-vote request never changes the receiver's term or ballot.
	TestCore follower(config(2), empty(2)); follower.step(Start{});
	auto answer = follower.step(Receive{1, PreVoteRequest{5, 0, 0}});
	auto reply = find<Send>(answer);
	auto pre = reply ? std::get_if<PreVoteResponse>(&reply->message) : nullptr;
	check(pre && pre->granted && pre->request_term == 5 && follower.term() == 0 && !follower.durable_hard_state().voted_for && !find<Persist>(answer),
		"a pre-vote is granted without changing the receiver's term or ballot");
	// A refusal that carries a higher term updates the pre-candidate's term.
	TestCore pre_candidate(config(1), empty(1)); pre_candidate.step(Start{});
	auto asked = pre_candidate.step(Tick{100, 100});
	check(!find<Persist>(asked) && pre_candidate.term() == 0, "an expired timer sends pre-votes, not a campaign");
	auto refused = pre_candidate.step(Receive{2, PreVoteResponse{7, 1, false}});
	check(pre_candidate.term() == 7 && find<Persist>(refused), "a refusal with a higher term updates the pre-candidate's term");
	// A pre-vote whose candidate's log is behind is refused, and never starts a campaign.
	RecoveredState ahead = empty(2); ahead.hard = HardState{2, std::nullopt, 0}; ahead.entries = {{1, 2, EntryKind::NoOp, {}}};
	TestCore current(config(2), ahead); current.step(Start{});
	auto stale_actions = current.step(Receive{1, PreVoteRequest{3, 0, 0}});
	auto stale = find<Send>(stale_actions);
	auto stale_reply = stale ? std::get_if<PreVoteResponse>(&stale->message) : nullptr;
	check(stale_reply && !stale_reply->granted && current.term() == 2, "a pre-vote from a stale log is refused");
	// The guard: a follower that heard from its leader within election_min ignores a vote
	// request, unless it comes from a leadership transfer.
	Network cluster; cluster.start(); cluster.elect();
	auto& voter = cluster.host(2);
	const Term term = voter.core->term();
	auto ignored = voter.core->step(Receive{3, VoteRequest{term + 1, voter.core->last_index(), voter.core->term()}});
	check(ignored.empty() && voter.core->term() == term, "a vote request within election_min of the leader's contact is ignored");
	auto transfer = voter.core->step(Receive{3, VoteRequest{term + 1, voter.core->last_index(), voter.core->term(), true}});
	check(voter.core->term() == term + 1 && find<Persist>(transfer), "a transfer's vote request passes the guard");
	// A leader is a current leader: it refuses pre-votes and ignores untransferred votes, so a
	// rejoining node with an up-to-date log cannot depose it.
	{
		Network rejoin; rejoin.start(); rejoin.elect();
		auto& leading = *rejoin.host(1).core;
		const Term held = leading.term();
		auto asked = leading.step(Receive{3, PreVoteRequest{held + 1, leading.last_index(), leading.term()}});
		auto answer = find<Send>(asked);
		auto refusal = answer ? std::get_if<PreVoteResponse>(&answer->message) : nullptr;
		check(refusal && !refusal->granted && leading.term() == held, "a leader refuses a pre-vote");
		auto voted = leading.step(Receive{3, VoteRequest{held + 1, leading.last_index(), leading.term()}});
		check(voted.empty() && leading.role() == Role::Leader && leading.term() == held, "a leader ignores an untransferred vote request");
	}
	// CheckQuorum: a leader whose voters stop answering steps down within election_max.
	Network quiet; quiet.start(); quiet.elect();
	auto& leader = quiet.host(1);
	quiet.isolated = {2, 3};
	for (std::uint64_t now = quiet.now + 10; now <= quiet.now + 400 && leader.core->role() == Role::Leader; now += 10) {
		leader.core->step(Tick{now, 150});
	}
	check(leader.core->role() == Role::Follower, "a leader without answers from a quorum steps down");
}

void replication_and_restart() {
	Network cluster; cluster.start(); cluster.elect();
	check(cluster.host(1).core->committed() == 1 && cluster.host(1).core->applied() == 1, "leader no-op commits and applies through durable majority");
	cluster.consume(1, cluster.host(1).core->step(Propose{7, "command"})); cluster.pump(); cluster.tick(120); cluster.pump();
	for (NodeId id : {1u, 2u, 3u}) { check(cluster.host(id).applied_commands == std::vector<std::string>{"command"}, "each voter applies command once"); }
	for (NodeId id : {1u, 2u, 3u}) {
		auto& host = cluster.host(id); host.restart(); cluster.consume(id, host.core->step(Start{}));
		check(host.applied_commands == std::vector<std::string>{"command"}, "restart rebuilds only durable committed application state");
	}
}

void affirmative_majority_and_inheritance() {
	TestCore candidate(config(1, 5), empty(1, 5)); candidate.step(Start{});
	auto initial = campaign(candidate, Tick{100, 100}); candidate.step(Persisted{find<Persist>(initial)->token});
	candidate.step(Receive{2, VoteResponse{1, true}}); candidate.step(Receive{3, VoteResponse{1, false}});
	check(candidate.role() == Role::Candidate, "two affirmative voters and denial cannot elect in five-voter configuration");
	candidate.step(Receive{2, VoteResponse{1, true}});
	check(candidate.role() == Role::Candidate, "duplicate affirmative vote cannot make a majority");
	auto elected = candidate.step(Receive{4, VoteResponse{1, true}});
	check(candidate.role() == Role::Leader && find<Persist>(elected), "third distinct affirmative voter elects and stages no-op");

	Network inherited;
	for (NodeId id : {1u, 2u}) {
		auto& host = inherited.host(id);
		host.journal.push_back(encode_storage_batch(StorageBatch{HardState{1, 3, 0}, LogMutation{1, {{1, 1, EntryKind::Command, "inherited"}}}}));
		host.restart();
	}
	inherited.start(); inherited.elect(); inherited.tick(120); inherited.pump();
	check(inherited.host(1).applied_commands == std::vector<std::string>{"inherited"} && inherited.host(1).core->committed() == 2,
		"current-term no-op commits inherited prefix without new user command");
}

void simultaneous_completions() {
	Network cluster(1); auto& host = cluster.host(1); host.auto_apply = false;
	cluster.start(); cluster.elect();
	cluster.consume(1, host.core->step(AppendNoOp{900}));  // the lazy lone voter's no-op (lazy-noop.md)
	check(host.applying && host.core->committed() == 1, "application completion may lag durable no-op commitment");
	host.auto_persist = false;
	cluster.consume(1, host.core->step(Propose{1, "next"}));
	check(host.pending && host.core->busy(), "new log persistence overlaps preceding application work");
	cluster.complete_apply(1);
	check(host.core->applied() == 1 && host.core->busy(), "Applied completion is retained during persistence");
	cluster.complete_disk(1);
	check(host.pending && !host.applying, "commit-index persistence precedes later application delivery");
	cluster.complete_disk(1);
	check(host.applying && host.core->committed() == 2, "later durable commitment delivers exactly one bounded range");
	cluster.complete_apply(1);
	check(host.applied_commands == std::vector<std::string>{"next"}, "overlapping disk/app work cannot lose completion");
}

void reads_and_partitions() {
	Network cluster; cluster.start(); cluster.elect();
	cluster.consume(1, cluster.host(1).core->step(Read{10}));
	check(cluster.host(1).ready_reads.empty(), "read cannot reuse election or preceding heartbeat responses");
	cluster.pump();
	check(cluster.host(1).ready_reads == std::vector<RequestId>{10}, "fresh quorum probe permits applied leader read");
	cluster.isolated.insert(1);
	cluster.consume(1, cluster.host(1).core->step(Read{11})); cluster.pump();
	check(cluster.host(1).ready_reads.size() == 1, "isolated old leader cannot complete a fresh read");
	cluster.now = 220;
	cluster.consume(2, cluster.host(2).core->step(Tick{220, 100})); cluster.pump();
	check(cluster.host(2).core->role() == Role::Leader, "surviving fixed majority elects successor under partition");
	cluster.isolated.clear(); cluster.tick(260); cluster.pump();
	check(cluster.host(1).core->role() == Role::Follower && cluster.host(1).ready_reads.size() == 1,
		"higher-term successor invalidates isolated leader's pending read");
}

void overlapping_reads_preserve_data() {
	Network cluster; cluster.start(); cluster.elect();
	cluster.consume(1, cluster.host(1).core->step(Propose{30, "delayed data"}));
	check(!cluster.network.empty(), "data replication starts before read admission");
	auto original = std::move(cluster.network.front()); cluster.network.pop_front();
	auto original_request = std::get<AppendRequest>(original.message);
	auto first = cluster.host(1).core->step(Read{31});
	auto second = cluster.host(1).core->step(Read{32});
	check(!find<Send>(first) && !find<Send>(second), "overlapping reads do not preempt outstanding data RPCs");
	cluster.consume(original.to, cluster.host(original.to).core->step(Receive{1, std::move(original.message)}));
	auto acknowledgement = std::find_if(cluster.network.begin(), cluster.network.end(), [&](const auto& envelope) {
		auto response = std::get_if<AppendResponse>(&envelope.message);
		return envelope.from == original.to && response && response->rpc == original_request.rpc;
	});
	check(acknowledgement != cluster.network.end(), "real follower produces delayed correlated data acknowledgement");
	if (acknowledgement == cluster.network.end()) { return; }
	auto reply = std::move(*acknowledgement); cluster.network.erase(acknowledgement);
	cluster.consume(1, cluster.host(1).core->step(Receive{reply.from, std::move(reply.message)}));
	check(cluster.host(1).core->committed() == 2, "delayed data acknowledgement remains valid after two reads");
	check(cluster.host(1).ready_reads.empty(), "data RPC issued before reads cannot authorize them");
	cluster.pump();
	check(cluster.host(1).ready_reads == std::vector<RequestId>({31, 32}), "queued overlapping reads complete through fresh probes");
}

void application_lag_does_not_spin_reads() {
	Network cluster; auto& leader = cluster.host(1); leader.auto_apply = false;
	cluster.start(); cluster.elect();
	cluster.consume(1, leader.core->step(Read{35})); cluster.pump(100);
	check(cluster.network.empty() && leader.ready_reads.empty(), "quorum-ready read awaiting Applied stops probing without advancing time");
	cluster.complete_apply(1);
	check(leader.ready_reads == std::vector<RequestId>{35}, "application completion releases quorum-ready read");

	Network partial(5); partial.start(); partial.elect();
	partial.isolated = {3, 4, 5};
	partial.consume(1, partial.host(1).core->step(Read{36})); partial.pump(100);
	check(partial.network.empty() && partial.host(1).ready_reads.empty(), "responsive minority stops probing while remaining read quorum is partitioned");

	Network capacity; capacity.start(); capacity.elect(); capacity.isolated.insert(3);
	auto& smaller = capacity.host(2); auto state = smaller.recovered(); auto configuration = state.configuration;
	smaller.limits.log_entries = 1; smaller.limits.control_entries = 1;
	smaller.core = std::make_unique<TestCore>(std::move(configuration), std::move(state), smaller.limits);
	capacity.consume(2, smaller.core->step(Tick{100, 120})); capacity.consume(2, smaller.core->step(Start{}));
	capacity.consume(1, capacity.host(1).core->step(Propose{37, "peer at capacity"})); capacity.pump(100);
	check(capacity.network.empty() && capacity.host(1).core->committed() == 1, "capacity rejection backs off without a fixed-time replication loop");
}

void stale_rpc_and_failure_transitions() {
	Network cluster; cluster.start(); cluster.elect();
	cluster.consume(1, cluster.host(1).core->step(Propose{40, "delayed"}));
	auto old = std::get<AppendRequest>(cluster.network.front().message);
	cluster.host(1).core->step(Tick{140, 100}); // Retry replaces expired RPC correlation.
	auto late_success = cluster.host(1).core->step(Receive{2, AppendResponse{1, old.rpc, true, 2, 3, old.read_probe}});
	check(find<Persist>(late_success), "a replaced RPC's success in this term still matches the follower and commits");
	cluster.consume(1, std::move(late_success)); cluster.network.clear();
	auto stale_failure = cluster.host(1).core->step(Receive{2, AppendResponse{1, old.rpc, false, 0, 1, old.read_probe}});
	check(stale_failure.empty() && cluster.host(1).core->committed() == 2 && cluster.host(1).core->progress(2) == Index{2},
		"an old failure cannot rewind a replaced RPC");
	auto higher = cluster.host(1).core->step(Receive{2, AppendResponse{2, old.rpc, false, 0, 1, old.read_probe}});
	check(find<Persist>(higher) && cluster.host(1).core->role() == Role::Follower && cluster.host(1).core->term() == 2,
		"valid higher term persists before obsolete RPC correlation is filtered");

	for (unsigned transition = 1; transition <= 5; ++transition) {
		Network failed(1); auto& host = failed.host(1); host.auto_persist = false; failed.start();
		failed.consume(1, host.core->step(Tick{100, 100}));
		for (unsigned phase = 1; phase < transition; ++phase) {
			failed.complete_disk(1);
			if (!host.pending) { failed.consume(1, host.core->step(Propose{phase, "command"})); }
		}
		check(host.pending.has_value(), "term/no-op/commit/command transition has pending storage");
		if (!host.pending) { continue; }
		auto failure = host.core->step(Failed{FailureSource::Storage, host.pending->token, "injected failure"});
		check(find<Fenced>(failure) && !find<Send>(failure) && !find<Committed>(failure), "each persistence transition fences before dependent effects");
	}
}

// An append whose round trip outlasts rpc_timeout is re-sent; the follower's late success
// still proves its log and commits, while a late failure, or a success past the leader's
// log, changes nothing.
void late_append_responses() {
	Network cluster; cluster.start(); cluster.elect();
	auto& leader = *cluster.host(1).core;
	cluster.consume(1, leader.step(Propose{50, "late"}));
	std::deque<Envelope> late; std::swap(late, cluster.network);
	check(late.size() == 2, "the command goes to both followers");
	cluster.consume(1, leader.step(Tick{140, 100}));
	std::deque<Envelope> resent; std::swap(resent, cluster.network);
	auto retried = [&](NodeId to) {
		return std::any_of(resent.begin(), resent.end(), [&](const Envelope& e) {
			auto request = std::get_if<AppendRequest>(&e.message);
			return e.to == to && request && request->entries.size() == 1 && request->rpc != std::get<AppendRequest>(late[to - 2].message).rpc;
		});
	};
	check(late.size() == 2 && late[0].to == 2 && late[1].to == 3 && retried(2) && retried(3), "past rpc_timeout both flights are re-sent");
	if (late.size() != 2) { return; }
	const auto three = std::get<AppendRequest>(late[1].message).rpc;
	const auto matched = leader.progress(3);
	auto failure = leader.step(Receive{3, AppendResponse{1, three, false, 0, 1, 0}});
	auto beyond = leader.step(Receive{3, AppendResponse{1, three, true, leader.last_index() + 1, leader.last_index() + 2, 0}});
	check(failure.empty() && beyond.empty() && leader.progress(3) == matched, "a late failure, or a success past the leader's log, is stale");
	for (auto& envelope : late) { cluster.consume(envelope.to, cluster.host(envelope.to).core->step(Receive{1, std::move(envelope.message)})); }
	std::deque<Envelope> answers; std::swap(answers, cluster.network);
	check(answers.size() == 2, "both followers answer the superseded request");
	for (auto& answer : answers) {
		if (answer.from != 2) { continue; }
		cluster.consume(1, leader.step(Receive{2, std::move(answer.message)}));
	}
	check(leader.progress(2) == Index{2} && leader.committed() == 2, "the late success matches voter two and commits the command");
	for (auto& answer : answers) { if (answer.from == 3) { cluster.network.push_back(std::move(answer)); } }
	for (auto& envelope : resent) { cluster.network.push_back(std::move(envelope)); }
	cluster.pump(); cluster.tick(160); cluster.pump();
	check(leader.progress(3) == Index{2} && leader.committed() == 2, "the re-sent flights' answers change nothing further");
	for (NodeId id : {1u, 2u, 3u}) { check(cluster.host(id).applied_commands == std::vector<std::string>{"late"}, "each voter applies the late command once"); }
}

// A read's probe flight times out and is re-sent; the follower's answer to the superseded
// flight still proves contact after the read's admission, so it releases the read.
void late_append_read_probe() {
	Network cluster; cluster.start(); cluster.elect();
	auto& leader = *cluster.host(1).core; auto& follower = *cluster.host(2).core;
	cluster.consume(1, leader.step(Read{60}));
	std::deque<Envelope> probes; std::swap(probes, cluster.network);
	auto probe = std::find_if(probes.begin(), probes.end(), [](const Envelope& e) { return e.to == 2; });
	auto request = probe == probes.end() ? nullptr : std::get_if<AppendRequest>(&probe->message);
	check(request && request->read_probe != 0 && cluster.host(1).ready_reads.empty(), "a read sends a probe to voter two and waits for its quorum");
	if (!request) { return; }
	const auto original = request->rpc, token = request->read_probe;
	cluster.consume(1, leader.step(Tick{140, 100}));
	std::deque<Envelope> resent; std::swap(resent, cluster.network);
	auto again = std::find_if(resent.begin(), resent.end(), [&](const Envelope& e) {
		auto repeat = std::get_if<AppendRequest>(&e.message); return e.to == 2 && repeat && repeat->rpc != original && repeat->read_probe == token;
	});
	check(again != resent.end(), "past rpc_timeout the probe flight is re-sent under the same probe");
	cluster.consume(2, follower.step(Receive{1, std::move(probe->message)}));
	std::deque<Envelope> answers; std::swap(answers, cluster.network);
	check(answers.size() == 1 && answers[0].to == 1, "voter two answers the superseded probe request");
	if (answers.size() != 1) { return; }
	cluster.consume(1, leader.step(Receive{2, std::move(answers[0].message)}));
	check(cluster.host(1).ready_reads == std::vector<RequestId>{60}, "the superseded flight's success acknowledges the read probe");
}

// A success from an older term never counts, though the follower held those entries then:
// here a later leader has truncated them, and counting it would commit index 4 on two voters.
void stale_append_responses() {
	Network cluster(5); cluster.start(); cluster.elect();
	auto& one = *cluster.host(1).core;
	for (RequestId request : {60u, 61u, 62u}) { cluster.consume(1, one.step(Propose{request, "doomed"})); }
	// Only voter two takes indexes 2 to 4 in term 1; its acknowledgement through 4 is held back.
	std::optional<AppendResponse> stale;
	for (int round = 0; round != 8 && !stale; ++round) {
		std::deque<Envelope> sent; std::swap(sent, cluster.network);
		for (auto& envelope : sent) {
			auto response = std::get_if<AppendResponse>(&envelope.message);
			if (envelope.from == 1 && envelope.to == 2) { cluster.consume(2, cluster.host(2).core->step(Receive{1, std::move(envelope.message)})); }
			else if (envelope.from == 2 && response && response->matched == 4) { stale = *response; }
			else if (envelope.from == 2 && envelope.to == 1) { cluster.consume(1, one.step(Receive{2, std::move(envelope.message)})); }
		}
	}
	cluster.network.clear();
	check(stale && stale->term == 1 && stale->matched == 4 && cluster.host(2).core->last_index() == 4, "voter two acknowledges indexes 2 to 4 in term 1");
	if (!stale) { return; }
	// Voter three leads term 2 without one and two, then replaces their indexes 2 to 4.
	cluster.isolated = {1, 2};
	cluster.now = 250; cluster.consume(3, cluster.host(3).core->step(Tick{250, 140})); cluster.pump();
	check(cluster.host(3).core->role() == Role::Leader && cluster.host(3).core->term() == 2, "voter three leads term 2 with four and five");
	cluster.isolated = {1};
	cluster.now = 300; cluster.consume(3, cluster.host(3).core->step(Tick{300, 140})); cluster.pump();
	cluster.isolated.clear();
	cluster.now = 340; cluster.consume(3, cluster.host(3).core->step(Tick{340, 140})); cluster.pump();
	check(cluster.host(1).core->last_index() == 2 && cluster.host(2).core->last_index() == 2 && cluster.host(2).core->term() == 2,
		"term 2 truncates voters one and two to index 2");
	// Voter one leads term 3 with four and five; only four takes indexes 4 and 5.
	cluster.isolated = {2, 3};
	cluster.now = 450; cluster.consume(1, one.step(Tick{450, 100})); cluster.pump();
	check(one.role() == Role::Leader && one.term() == 3 && one.committed() == 3, "voter one leads term 3 and commits its no-op");
	cluster.isolated = {2, 3, 5};
	for (RequestId request : {63u, 64u}) { cluster.consume(1, one.step(Propose{request, "current"})); cluster.pump(); }
	check(one.last_index() == 5 && one.progress(4) == Index{5} && one.committed() == 3, "two of five voters cannot commit index 4");
	auto output = one.step(Receive{2, *stale});
	check(output.empty() && one.progress(2) == Index{0} && one.committed() == 3,
		"a term-1 acknowledgement through index 4 neither matches voter two nor commits index 4");
}

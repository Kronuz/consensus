// Core's membership cases: formats and scripts, retirement, leadership transfer, witnesses, founding, limits by position and learners
#include "consensus_test_support.h"

using namespace consensus_test_detail;

// Track C, D7: pre-vote, the leader-contact guard, and CheckQuorum.
// Track C, D1: the membership's encoding, the storage batch that carries it, and the
// checkpoint bundle version that records a base membership.
void membership_formats() {
	using kronuz::journal::Corruption;
	Limits limits;
	Membership m{{{1, 1, MemberRole::Voter}, {2, 2, MemberRole::Voter}, {5, 9, MemberRole::Learner}, {6, 6, MemberRole::Witness}}, 7, 2};
	auto bytes = encode_membership(m);
	check(decode_membership(bytes) == m, "a membership round-trips");
	auto rejects = [&](std::string b) { return throws([&] { (void)decode_membership(b); }); };
	auto damaged = [&](auto change) { Membership x = m; change(x); return encode_membership(x); };
	check(rejects("XXXX" + bytes.substr(4)), "a membership with another magic is refused");
	check(rejects(bytes.substr(0, bytes.size() - 1)) && rejects(bytes + "x"), "a truncated or extended membership is refused");
	check(rejects(damaged([](Membership& x) { std::swap(x.members[0], x.members[1]); })), "unsorted incarnations are refused");
	check(rejects(damaged([](Membership& x) { x.members[1].incarnation = 1; })), "a repeated incarnation is refused");
	check(rejects(damaged([](Membership& x) { x.next_incarnation = 6; })), "an incarnation at or above the counter is refused");
	check(rejects(damaged([](Membership& x) { x.leaving = 5; })), "a learner cannot be leaving");
	check(rejects(damaged([](Membership& x) { for (auto& y : x.members) { y.role = MemberRole::Learner; } x.leaving = 0; })), "a membership without a voter is refused");
	auto role = bytes; role[4 + 8 + 8 + 16] = 3;  // the first member's role
	check(rejects(role), "an unknown role is refused");
	// Storage: a batch holding a Configuration entry uses the membership magic, which a
	// reader before it refuses; a batch without one keeps its bytes.
	StorageBatch plain{std::nullopt, LogMutation{1, {{1, 1, EntryKind::NoOp, {}}}}};
	StorageBatch changing{std::nullopt, LogMutation{1, {{1, 1, EntryKind::Configuration, bytes}}}};
	auto plain_bytes = encode_storage_batch(plain), changing_bytes = encode_storage_batch(changing);
	check(plain_bytes.substr(0, 8) != changing_bytes.substr(0, 8), "a batch with a configuration has its own magic");
	StorageBatch hard{HardState{1, 1, 0}, std::nullopt};
	{
		Recovery recovery(config(1), limits);
		recovery.replay(1, encode_initialization(config(1)));
		recovery.replay(2, encode_storage_batch(hard));
		recovery.replay(3, changing_bytes);
		auto recovered = recovery.finish(3);
		check(recovered.entries.size() == 1 && recovered.entries[0].payload == bytes, "a configuration batch replays");
	}
	auto as_plain = changing_bytes; std::copy(plain_bytes.begin(), plain_bytes.begin() + 8, as_plain.begin());
	check(throws([&] {
		Recovery recovery(config(1), limits);
		recovery.replay(1, encode_initialization(config(1)));
		recovery.replay(2, encode_storage_batch(hard));
		recovery.replay(3, as_plain);
	}), "a configuration entry under the old magic is refused");
	// Checkpoint: a base membership makes the bundle version 3 and round-trips.
	RecoveredState state = empty(1); state.hard = HardState{1, 1, 1}; state.base_index = state.applied_index = 1; state.base_term = 1;
	kronuz::journal::ArtifactDescriptor application{{'A'}, 5, 7};
	auto fixed = encode_checkpoint(CheckpointBundle{40, application, state});
	state.membership = m;
	auto versioned = encode_checkpoint(CheckpointBundle{40, application, state});
	check(fixed.substr(0, 8) != versioned.substr(0, 8), "a bundle with a membership is version 3");
	auto decoded = decode_checkpoint(versioned, config(1), 40, application);
	check(decoded.state.membership == m && !decode_checkpoint(fixed, config(1), 40, application).state.membership, "a bundle's membership round-trips, and a fixed one has none");
}

// Track C, D1, D3, and D4, scripted where random schedules rarely go.
void membership_scripts() {
	auto removal = [](const Membership& m, NodeId gone) {
		Membership next = m;
		std::erase_if(next.members, [&](const Member& x) { return x.incarnation == gone; });
		return next;
	};
	// D1: a configuration entry in a suffix a new leader replaces rolls the node's membership
	// back to the one before it.
	{
		Network cluster(4); cluster.start(); cluster.elect(1);
		auto& old_leader = cluster.host(1);
		const Membership founding = old_leader.core->membership();
		cluster.isolated = {2, 3, 4};
		auto placed = old_leader.core->step(ChangeMembership{900, removal(founding, 4)});
		cluster.consume(1, std::move(placed));
		check(voter_count(old_leader.core->membership()) == 3, "the leader uses its uncommitted configuration at once");
		cluster.isolated = {1};
		for (unsigned round = 0; round < 300; ++round) { cluster.tick(cluster.now + 10); cluster.pump(); }
		NodeId leader = 0;
		for (NodeId id : {2u, 3u, 4u}) { if (cluster.host(id).core->role() == Role::Leader) { leader = id; } }
		check(leader != 0, "the other voters elect a leader without the configuration");
		cluster.isolated.clear();
		for (unsigned round = 0; round < 200; ++round) { cluster.tick(cluster.now + 10); cluster.pump(); }
		check(old_leader.core->membership() == founding, "a replaced configuration entry rolls the membership back");
	}
	// D3(a), exactly: a leader whose commit index is from an earlier term (recovered at
	// commit 1, term 1) wins term 2 and has not committed its no-op: a change is refused.
	{
		RecoveredState state = empty(1, 4); state.hard = HardState{1, 1, 1}; state.entries = {{1, 1, EntryKind::NoOp, {}}};
		TestCore leader(config(1, 4), state); leader.step(Start{}); leader.step(Applied{1});
		auto ballot_actions = campaign(leader, Tick{100, 100});
		auto ballot = find<Persist>(ballot_actions);
		if (ballot) { leader.step(Persisted{ballot->token}); }
		leader.step(Receive{2, VoteResponse{2, true}});
		auto second = leader.step(Receive{3, VoteResponse{2, true}});
		auto noop = find<Persist>(second);
		if (noop) { leader.step(Persisted{noop->token}); }
		check(leader.role() == Role::Leader && leader.committed() == 1 && !leader.can_change_membership(), "a leader with only an earlier term's commit");
		auto refusal_actions = leader.step(ChangeMembership{903, removal(leader.membership(), 4)});
		auto refused = find<Reject>(refusal_actions);
		check(refused && refused->reason == RejectReason::NotReady, "a change before the leader commits in its term is refused (D3(a))");
	}
	// D4: a leader that removes itself does not count itself: with one peer's acknowledgement
	// of the removal, out of three remaining voters, the removal does not commit.
	{
		TestCore leader(config(1, 4), empty(1, 4)); leader.step(Start{});
		auto ballot_actions = campaign(leader, Tick{100, 100});  // find returns into it
		auto ballot = find<Persist>(ballot_actions);
		if (ballot) { leader.step(Persisted{ballot->token}); }
		leader.step(Receive{2, VoteResponse{1, true}});
		auto elected = leader.step(Receive{3, VoteResponse{1, true}});
		auto noop = find<Persist>(elected);
		Actions sent;
		if (noop) { sent = leader.step(Persisted{noop->token}); }
		for (NodeId peer : {2u, 3u}) {
			if (auto append = append_to(sent, peer)) {
				auto actions = leader.step(Receive{peer, AppendResponse{1, append->rpc, true, 1, 2, 0}});
				if (auto commit = find<Persist>(actions)) { leader.step(Persisted{commit->token}); }
			}
		}
		check(leader.committed() == 1 && leader.can_change_membership(), "the self-removal fixture committed its no-op");
		auto placed = leader.step(ChangeMembership{904, removal(leader.membership(), 1)});
		auto entry = find<Persist>(placed);
		Actions flights;
		if (entry) { flights = leader.step(Persisted{entry->token}); }
		auto append = append_to(flights, 2);
		if (append) {
			auto actions = leader.step(Receive{2, AppendResponse{1, append->rpc, true, 2, 3, 0}});
			if (auto commit = find<Persist>(actions)) { leader.step(Persisted{commit->token}); }
		}
		check(append && leader.committed() == 1, "a self-removing leader does not count itself toward the new membership's quorum");
	}
	// D3(a): a new leader that has not committed an entry of its term refuses a change.
	{
		Network cluster(4); cluster.start(); cluster.elect(1);
		cluster.isolated = {1, 3};  // 2 and 4 cannot commit 2's no-op among four voters
		for (unsigned round = 0; round < 300 && cluster.host(2).core->role() != Role::Leader; ++round) {
			cluster.tick(cluster.now + 10); cluster.pump();
			if (cluster.host(4).core->role() == Role::Leader) { std::swap(cluster.hosts.at(2), cluster.hosts.at(4)); break; }
		}
		Core* fresh = nullptr; NodeId fresh_id = 0;
		for (NodeId id : {2u, 4u}) { if (cluster.host(id).core->role() == Role::Leader) { fresh = cluster.host(id).core.get(); fresh_id = id; } }
		if (!fresh) {
			// Without 1 and 3 there is no quorum of four, so elect 2 with 3's vote, then cut 3.
			cluster.isolated = {1};
			for (unsigned round = 0; round < 300 && !fresh; ++round) {
				cluster.tick(cluster.now + 10); cluster.pump();
				for (NodeId id : {2u, 3u, 4u}) { if (cluster.host(id).core->role() == Role::Leader) { fresh = cluster.host(id).core.get(); fresh_id = id; } }
			}
		}
		check(fresh != nullptr, "a new leader is elected");
		if (fresh) {
			// Its no-op is placed; cut it off from all but one peer, so the no-op cannot commit.
			std::set<NodeId> cut;
			for (NodeId id : {1u, 2u, 3u, 4u}) { if (id != fresh_id) { cut.insert(id); } }
			cluster.isolated = cut;
			auto proposal = fresh->step(Propose{901, "after election"});
			cluster.consume(fresh_id, std::move(proposal));
			const bool committed_own = fresh->committed() && fresh->can_change_membership();
			auto refused = fresh->step(ChangeMembership{902, removal(fresh->membership(), fresh_id == 4 ? 3 : 4)});
			auto r = find<Reject>(refused);
			check(committed_own || (r && r->reason == RejectReason::NotReady), "a leader refuses a change before committing an entry of its term");
		}
	}
}

void terminal_retirement() {
 auto state = empty(1); state.hard = HardState{1, 1, 1};
 for (Index index = 1; index <= 4096; ++index) {
  state.entries.push_back({index, 1, EntryKind::Command, std::string(index == 4096 ? 1024 * 1024 : 1024, 'x')});
 }
 TestCore core(config(1), std::move(state));
 core.step(Start{}); core.step(Applied{1});
 auto frozen = core.step_capture(LocalCheckpoint{11, 7, 1, 1, config(1).cluster, config(1).configuration});
 check(frozen.capture && frozen.capture->size() == 4095, "terminal fixture retains a frozen suffix");
 core.begin_retirement(); core.begin_retirement();
 check(core.retained_log_bytes() == 0 && core.retired_log_entries() == 4096,
  "terminal close detaches live history without destroying payloads");
 check(frozen.capture && throws([&] { frozen.capture->entry(0); }), "terminal close invalidates frozen capabilities");
 check(core.step(Tick{1000, 100}).empty() && core.step(Propose{12, "closed"}).empty(),
  "terminal close suppresses elections and new persistence");
 unsigned turns = 0;
 while (!core.retirement_drained()) {
  detail::RetirementBudget budget{7, 1024 * 1024};
  auto count = core.retired_log_entries(), bytes = core.retired_log_bytes();
  core.retirement_step(budget);
  check(count - core.retired_log_entries() <= 7 && bytes - core.retired_log_bytes() <= 1024 * 1024,
   "terminal turns bound physical log reclamation");
  check(++turns < 10000, "maximum legal payload cannot stall terminal reclamation");
  if (turns >= 10000) { break; }
 }
 check(turns > 500 && core.retirement_drained(), "terminal owner yields until all live history is physically retired");
 detail::RetirementBudget budget;
 check(core.retirement_step(budget), "terminal drain is idempotent");
}

void leadership_transfer() {
	// A caught-up target receives TimeoutNow at once, campaigns with the transfer flag, and
	// wins; the old leader refuses proposals until then.
	Network cluster; cluster.start(); cluster.elect();
	auto& leader = *cluster.host(1).core;
	const Term term = leader.term();
	auto started = leader.step(TransferLeadership{40, 2});
	check(leader.transferring() && !find<Reject>(started), "a leader starts a transfer to a voter");
	auto send = find<Send>(started);
	auto now = send ? std::get_if<TimeoutNow>(&send->message) : nullptr;
	check(now && send->peer == 2 && now->term == term && now->last_index == leader.last_index(), "a caught-up target gets TimeoutNow at once");
	auto refused = leader.step(Propose{41, "late"});
	check(find<Reject>(refused) && find<Reject>(refused)->reason == RejectReason::Busy, "a transferring leader refuses proposals");
	auto second = leader.step(TransferLeadership{42, 3});
	check(find<Reject>(second) && find<Reject>(second)->reason == RejectReason::Busy, "one transfer at a time");
	cluster.consume(1, std::move(started)); cluster.pump();
	check(cluster.host(2).core->role() == Role::Leader && cluster.host(2).core->term() == term + 1 && leader.role() == Role::Follower && !leader.transferring(),
		"the target wins at the next term and the old leader follows");

	// Invalid targets: itself, a stranger, and any request to a follower.
	auto& next = *cluster.host(2).core;
	auto self = next.step(TransferLeadership{43, 2});
	check(find<Reject>(self) && find<Reject>(self)->reason == RejectReason::InvalidTarget, "a leader cannot transfer to itself");
	auto stranger = next.step(TransferLeadership{44, 9});
	check(find<Reject>(stranger) && find<Reject>(stranger)->reason == RejectReason::InvalidTarget, "a transfer target must be a member");
	auto follower = leader.step(TransferLeadership{45, 3});
	check(find<Reject>(follower) && find<Reject>(follower)->reason == RejectReason::NotLeader, "only a leader transfers");

	// A lagging target is caught up first; TimeoutNow follows its match.
	Network lag; lag.start(); lag.elect();
	lag.isolated = {3};
	lag.consume(1, lag.host(1).core->step(Propose{50, "missed"})); lag.pump();
	lag.isolated.clear();
	auto behind = lag.host(1).core->step(TransferLeadership{51, 3});
	bool early = false;
	for (const auto& action : behind) { if (auto s = std::get_if<Send>(&action)) { early |= std::holds_alternative<TimeoutNow>(s->message); } }
	check(!early, "a lagging target gets no TimeoutNow before it matches");
	lag.consume(1, std::move(behind)); lag.pump();
	// The append lost during isolation is retried after rpc_timeout, within the transfer.
	for (std::uint64_t from = lag.now, t = from + 10; t <= from + 150 && lag.host(3).core->role() != Role::Leader; t += 10) { lag.tick(t); lag.pump(); }
	check(lag.host(3).core->role() == Role::Leader && lag.host(3).core->last_index() >= 3, "the caught-up target wins");

	// A lost TimeoutNow is resent on the next heartbeat.
	Network lossy; lossy.start(); lossy.elect();
	lossy.isolated = {2};
	lossy.consume(1, lossy.host(1).core->step(TransferLeadership{55, 2})); lossy.pump();
	lossy.isolated.clear();
	for (std::uint64_t from = lossy.now, t = from + 10; t <= from + 150 && lossy.host(2).core->role() != Role::Leader; t += 10) { lossy.tick(t); lossy.pump(); }
	check(lossy.host(2).core->role() == Role::Leader, "a transfer survives a lost TimeoutNow");

	// A transfer to an unreachable target aborts after one election timeout.
	Network gone; gone.start(); gone.elect();
	gone.isolated = {2};
	auto& stuck = *gone.host(1).core;
	gone.consume(1, stuck.step(TransferLeadership{60, 2})); gone.pump();
	for (std::uint64_t from = gone.now, t = from + 10; t <= from + 220; t += 10) { gone.tick(t); gone.pump(); }
	check(stuck.role() == Role::Leader && !stuck.transferring(), "an unfinished transfer aborts after an election timeout");
	auto resumed = stuck.step(Propose{61, "after"});
	check(find<ProposalPlaced>(resumed) || find<Persist>(resumed), "proposals resume after an abort");

	// The target acts only as the sender's follower in its term, and once per token.
	Network rules; rules.start(); rules.elect();
	auto& target = *rules.host(2).core;
	const Term current = target.term();
	auto wrong_sender = target.step(Receive{3, TimeoutNow{current, target.last_index(), 7}});
	check(target.role() == Role::Follower && target.term() == current && wrong_sender.empty(), "TimeoutNow from a non-leader is ignored");
	auto wrong_index = target.step(Receive{1, TimeoutNow{current, target.last_index() + 1, 7}});
	check(target.role() == Role::Follower && wrong_index.empty(), "TimeoutNow naming another last index is ignored");
	auto acted = target.step(Receive{1, TimeoutNow{current, target.last_index(), 7}});
	auto ballot = find<Persist>(acted);
	bool flagged = false;
	for (const auto& action : acted) {
		if (auto s = std::get_if<Send>(&action); s) { if (auto v = std::get_if<VoteRequest>(&s->message)) { flagged = v->transfer; } }
	}
	check(ballot && target.role() == Role::Candidate && target.term() == current + 1, "TimeoutNow starts a campaign without pre-vote");
	rules.consume(2, std::move(acted));
	for (const auto& envelope : rules.network) { if (auto v = std::get_if<VoteRequest>(&envelope.message)) { flagged = v->transfer; } }
	check(flagged, "a transfer's vote requests carry the transfer flag");
	// A higher term is adopted, as from any message, but does not start a campaign.
	Network ahead; ahead.start(); ahead.elect();
	auto& later = *ahead.host(2).core;
	const Term before = later.term();
	later.step(Receive{1, TimeoutNow{before + 1, later.last_index(), 7}});
	check(later.role() == Role::Follower && later.term() == before + 1, "TimeoutNow from another term never starts a campaign");
}

void witnesses() {
	using R = MemberRole;
	// D9's mixes: 2 + witness, and inside a replacement's window 3 + 1 or 2 + 2.
	auto valid = [](Membership m) { return !throws([&] { validate_membership(m, Limits{}); }); };
	check(valid({{{1, 1, R::Voter}, {2, 2, R::Voter}, {3, 3, R::Witness}}, 4, 0}), "2 + witness is a valid group");
	check(!valid({{{1, 1, R::Voter}, {2, 2, R::Voter}, {3, 3, R::Voter}, {4, 4, R::Witness}}, 5, 0}), "3 + witness outside a window is refused");
	check(valid({{{1, 1, R::Voter}, {2, 2, R::Voter}, {3, 3, R::Voter}, {4, 4, R::Witness}}, 5, 1}), "3 + witness while a data voter leaves");
	check(valid({{{1, 1, R::Voter}, {2, 2, R::Voter}, {3, 3, R::Witness}, {4, 4, R::Witness}}, 5, 3}), "2 + 2 witnesses while the witness leaves");
	check(!valid({{{1, 1, R::Voter}, {2, 2, R::Voter}, {3, 3, R::Witness}, {4, 4, R::Witness}}, 5, 0}), "two witnesses outside a window are refused");
	check(!valid({{{1, 1, R::Voter}, {3, 3, R::Witness}}, 4, 0}), "1 + witness is refused");

	// A witness that wins an election refuses work and hands leadership to a data voter.
	Network cluster;
	Membership founding{{{1, 1, R::Voter}, {2, 2, R::Voter}, {3, 3, R::Witness}}, 4, 0};
	for (NodeId id : {1u, 2u, 3u}) {
		auto state = empty(id); state.membership = founding;
		cluster.host(id).core = std::make_unique<TestCore>(config(id), std::move(state));
	}
	// Alone: a witness that wins refuses proposals and reads.
	auto lone_state = empty(3); lone_state.membership = founding;
	TestCore lone(config(3), std::move(lone_state)); lone.step(Start{});
	auto ballot = campaign(lone, Tick{100, 100});
	lone.step(Persisted{find<Persist>(ballot)->token});
	auto noop = lone.step(Receive{1, VoteResponse{lone.term(), true}});
	check(lone.role() == Role::Leader, "a witness can win an election");
	lone.step(Persisted{find<Persist>(noop)->token});
	auto refused = lone.step(Propose{70, "x"});
	check(find<Reject>(refused) && find<Reject>(refused)->reason == RejectReason::NotLeader, "a witness leader refuses proposals");
	auto unread = lone.step(Read{71});
	check(find<Reject>(unread) && find<Reject>(unread)->reason == RejectReason::NotLeader, "a witness leader refuses reads");
	// In a group: the witness wins, then hands leadership to a data voter.
	cluster.start();
	cluster.now = 200;
	auto& witness = *cluster.host(3).core;
	cluster.consume(3, campaign(witness, Tick{200, 100}));
	const Term led = witness.term();
	cluster.pump();
	for (std::uint64_t from = cluster.now, t = from + 10; t <= from + 400 && witness.role() == Role::Leader; t += 10) { cluster.tick(t); cluster.pump(); }
	const bool handed = cluster.host(1).core->role() == Role::Leader || cluster.host(2).core->role() == Role::Leader;
	check(handed && witness.role() == Role::Follower && witness.term() == led + 1, "the witness transfers leadership to a data voter");
	// With a data voter cut off, the witness hands off to the one that answers.
	{
		Network cut;
		for (NodeId id : {1u, 2u, 3u}) {
			auto state = empty(id); state.membership = founding;
			cut.host(id).core = std::make_unique<TestCore>(config(id), std::move(state));
		}
		cut.start(); cut.now = 200; cut.isolated = {1};
		auto& w3 = *cut.host(3).core;
		cut.consume(3, campaign(w3, Tick{200, 100})); cut.pump();
		for (std::uint64_t from = cut.now, t = from + 10; t <= from + 200 && cut.host(2).core->role() != Role::Leader; t += 10) { cut.tick(t); cut.pump(); }
		check(cut.host(2).core->role() == Role::Leader, "a witness hands off while a data voter is cut off");
	}
	// A witness checkpoints only through what every data voter has matched.
	auto bound_state = empty(3); bound_state.membership = founding;
	TestCore w(config(3), std::move(bound_state)); w.step(Start{});
	auto appended = w.step(Receive{1, AppendRequest{1, 9, 0, 0, 2, 0, {{1, 1, EntryKind::NoOp, {}}, {2, 1, EntryKind::Command, "x"}}, 1}});
	auto delivered = w.step(Persisted{find<Persist>(appended)->token});
	check(find<Committed>(delivered) && w.witness_bound() == 1, "a witness records the data voters' matched index");
	w.step(Applied{2});
	auto past = w.step(LocalCheckpoint{80, 5, 2, 1, w.configuration().cluster, w.configuration().configuration});
	check(find<Reject>(past) && find<Reject>(past)->reason == RejectReason::InvalidCheckpoint, "a witness refuses a checkpoint past the data voters");
	auto within = w.step(LocalCheckpoint{81, 6, 1, 1, w.configuration().cluster, w.configuration().configuration});
	check(find<PersistCheckpoint>(within) != nullptr, "a witness checkpoints within the data voters' match");
}

void checkpoint_with_configuration_suffix() {
	// A checkpoint's retained suffix can hold a Configuration entry above its base.
	RecoveredState state = empty(1);
	Membership next = fixed_membership(config(1));
	next.members.push_back({4, 4, MemberRole::Learner}); next.next_incarnation = 5;
	state.hard = HardState{1, std::nullopt, 2};
	state.base_index = 1; state.base_term = 1; state.applied_index = 1;
	state.entries = {{2, 1, EntryKind::Configuration, encode_membership(next)}};
	kronuz::journal::ArtifactDescriptor application{};
	bool encoded = !throws([&] {
		auto bytes = encode_checkpoint(state, 3, application);
		auto bundle = decode_checkpoint(bytes, state.configuration, 3, application);
		check(bundle.state.entries.size() == 1 && bundle.state.entries[0].kind == EntryKind::Configuration, "the suffix's Configuration entry round-trips");
	});
	check(encoded, "a checkpoint retains a Configuration entry in its suffix");
}

void founding_records() {
	using R = MemberRole;
	// An all-voter founding writes today's record; roles write RFTINIT2.
	check(encode_initialization(config(1), fixed_membership(config(1))) == encode_initialization(config(1)), "an all-voter founding keeps the RFTINIT1 record");
	Membership witness{{{1, 1, R::Voter}, {2, 2, R::Voter}, {3, 3, R::Witness}}, 4, 0};
	auto v2 = encode_initialization(config(1), witness);
	{
		Recovery recovery(config(1)); recovery.replay(1, v2);
		auto state = recovery.finish(1);
		check(state.membership == witness, "RFTINIT2 recovers the founding roles");
	}
	Membership stranger{{{1, 1, R::Voter}, {2, 2, R::Voter}, {4, 4, R::Witness}}, 5, 0};
	check(throws([&] { Recovery r(config(1)); r.replay(1, encode_initialization(config(1), stranger)); }), "founding roles must name the founding voters");
	{
		auto all_voters = encode_initialization(config(1), witness);
		Membership voters_only = witness; voters_only.members.back().role = R::Voter;
		auto bytes = encode_membership(voters_only);  // RFTINIT2 framing around an all-voter membership
		auto forged = all_voters.substr(0, all_voters.size() - encode_membership(witness).size()) + bytes;
		check(throws([&] { Recovery r(config(1)); r.replay(1, forged); }), "RFTINIT2 without a non-voter is not canonical");
	}
	for (std::size_t size = 0; size < v2.size(); ++size) {
		check(throws([&] { Recovery r(config(1)); r.replay(1, std::string_view(v2).substr(0, size)); }), "a truncated RFTINIT2 is corruption");
	}
	// A joiner's record names its identities and incarnation, no membership.
	FixedConfiguration joiner = config(7); joiner.voters.clear();
	auto join = encode_join(joiner);
	{
		Recovery recovery(joiner); recovery.replay(1, join);
		auto state = recovery.finish(1);
		check(state.membership && state.membership->members.empty(), "RFTJOIN1 recovers an empty membership");
		TestCore core(joiner, std::move(state)); core.step(Start{});
		auto quiet = core.step(Tick{1000, 100});
		check(!find<Send>(quiet) && !find<Persist>(quiet), "a joiner never campaigns");
	}
	check(throws([&] { Recovery r(joiner); r.replay(1, encode_initialization(config(1))); }), "a joiner's store refuses a founding record");
	check(throws([&] { Recovery r(config(1)); r.replay(1, join); }), "a founding store refuses a join record");
	FixedConfiguration other = joiner; other.local = 8;
	check(throws([&] { Recovery r(other); r.replay(1, join); }), "a join record names its own incarnation");
	check(throws([&] { (void)encode_join(config(1)); }), "a join record carries no voters");
	for (std::size_t size = 0; size < join.size(); ++size) {
		check(throws([&] { Recovery r(joiner); r.replay(1, std::string_view(join).substr(0, size)); }), "a truncated RFTJOIN1 is corruption");
	}
}

void limits_by_position() {
	// RFTM v2 carries limits; without them the bytes stay version 1.
	Membership plain = fixed_membership(config(1));
	Membership limited = plain; limited.limits = Limits{};
	check(encode_membership(plain).size() + 80 == encode_membership(limited).size() && decode_membership(encode_membership(limited)) == limited,
		"limits round-trip in a version 2 membership");
	Limits above; above.rpc_bytes = ceilings.rpc_bytes + 1;
	Membership too_big = plain; too_big.limits = above;
	check(throws([&] { (void)decode_membership(encode_membership(too_big)); }), "limits above the ceilings are corruption");
	Limits inconsistent; inconsistent.command_bytes = inconsistent.rpc_bytes + 1;
	Membership odd = plain; odd.limits = inconsistent;
	check(throws([&] { (void)decode_membership(encode_membership(odd)); }), "inconsistent limits are corruption");

	// The leader's node carries 2 MiB commands; its followers' nodes default to 1 MiB, so they
	// accept a raised command only by position.
	Limits wide_node; wide_node.command_bytes = 2 * 1024 * 1024;
	Network cluster(3, wide_node);
	for (NodeId id : {2u, 3u}) { cluster.hosts[id] = std::make_unique<Host>(id, 3); }
	cluster.start(); cluster.elect();
	auto& leader = *cluster.host(1).core;
	auto change = [&](Limits limits) {
		Membership next = leader.membership(); next.limits = limits;
		auto actions = leader.step(ChangeMembership{90, next});
		bool rejected = find<Reject>(actions) != nullptr;
		cluster.consume(1, std::move(actions)); cluster.pump(); cluster.tick(cluster.now + 30); cluster.pump();
		return !rejected;
	};
	const std::string big(1536 * 1024, 'b');
	Limits lowered = wide_node; lowered.command_bytes = 1024 * 1024;
	check(change(lowered), "a leader lowers the group's command limit");
	auto early = leader.step(Propose{91, big});
	check(find<Reject>(early) && find<Reject>(early)->reason == RejectReason::TooLarge, "a command above the group's limit is refused");
	// Raise: followers whose node limit is lower accept it by position.
	check(change(wide_node), "a leader raises the group's command limit back to its node's");
	cluster.consume(1, leader.step(Propose{92, big})); cluster.pump(); cluster.tick(cluster.now + 30); cluster.pump();
	for (NodeId id : {1u, 2u, 3u}) {
		auto& applied = cluster.host(id).applied_commands;
		check(!applied.empty() && applied.back().size() == big.size(), "every member applies a command admitted under raised limits");
	}
	// Lower: earlier entries stay valid, in the log and after a restart; new ones are refused.
	Limits low = wide_node; low.command_bytes = 512 * 1024;
	check(change(low), "a leader lowers the group's command limit");
	auto late = leader.step(Propose{93, std::string(700 * 1024, 'c')});
	check(find<Reject>(late) && find<Reject>(late)->reason == RejectReason::TooLarge, "a command above a lowered limit is refused");
	for (NodeId id : {2u, 3u}) {
		auto& host = cluster.host(id);
		check(!throws([&] { host.restart(); }), "a member recovers entries written before a lowering");
		cluster.consume(id, host.core->step(Start{}));
		check(!host.applied_commands.empty() && host.applied_commands.back().size() == big.size(), "the large command replays after a lowering");
	}
	// A group's command and RPC limits stay within the node's.
	Limits beyond = wide_node; beyond.rpc_bytes = 4 * 1024 * 1024; beyond.log_bytes = 128 * 1024 * 1024;
	check(!change(beyond), "RPC limits above the node's are refused");
	// A command limit below a Configuration entry's size does not wedge the group.
	Limits tiny = wide_node; tiny.command_bytes = 64; tiny.rpc_bytes = 4096;
	check(change(tiny), "a leader lowers the command limit below a membership's encoding");
	const auto before = leader.committed();
	check(change(wide_node) && leader.committed() > before && leader.group_limits() == wide_node, "a later membership change still commits and raises it back");
	// A retained-log limit below usage blocks proposals.
	Limits tight; tight.command_bytes = 1024; tight.rpc_bytes = 1024; tight.log_bytes = 1024; tight.members = 8;  // an RPC holds 8 members' encoding
	check(change(tight), "a leader lowers the retained-log limit below usage");
	auto blocked = leader.step(Propose{94, "x"});
	check(find<Reject>(blocked) && find<Reject>(blocked)->reason == RejectReason::LogFull, "a retained log above its lowered limit blocks proposals");
}

void learner_install_and_promotion() {
	// T4: a learner joins a group whose membership changed before the leader's checkpoint,
	// catches up by install with the base membership, and is promoted in place of a voter.
	using R = MemberRole;
	Network cluster; cluster.start(); cluster.elect();
	auto& leader = *cluster.host(1).core;
	auto settle = [&] { for (int i = 0; i < 4; ++i) { cluster.pump(); cluster.tick(cluster.now + 30); } cluster.pump(); };
	Membership with5 = leader.membership(); with5.members.push_back({5, 5, R::Learner}); with5.next_incarnation = 6;
	cluster.consume(1, leader.step(ChangeMembership{100, with5})); settle();
	cluster.consume(1, leader.step(Propose{101, "a"})); settle();
	const Index through = leader.applied();
	auto cp = leader.step(LocalCheckpoint{102, 1, through, leader.term(), config(1).cluster, config(1).configuration});
	auto persisted = find<PersistCheckpoint>(cp);
	check(persisted != nullptr, "the leader checkpoints past the membership change");
	if (!persisted) { return; }
	leader.step(Persisted{persisted->token});
	check(leader.base_index() == through && leader.base_membership() && leader.base_membership()->members.size() == 4, "the checkpoint's base membership names the learner added before it");

	FixedConfiguration joiner = config(6); joiner.voters.clear();
	cluster.hosts.emplace(6, std::make_unique<Host>(6, joiner));
	auto& learner = cluster.host(6);
	cluster.consume(6, learner.core->step(Tick{cluster.now, 100})); cluster.consume(6, learner.core->step(Start{}));
	Membership with6 = leader.membership(); with6.members.push_back({6, 6, R::Learner}); with6.next_incarnation = 7;
	cluster.consume(1, leader.step(ChangeMembership{103, with6})); settle();
	auto request = std::find_if(cluster.snapshots.begin(), cluster.snapshots.end(), [](const SnapshotNeeded& n) { return n.peer == 6; });
	check(request != cluster.snapshots.end(), "the leader asks for a snapshot for the new learner");
	if (request == cluster.snapshots.end()) { return; }
	const auto key = request->key;
	check(find<SnapshotTransmit>(leader.step(SnapshotSourceReady{6, key})) != nullptr, "the leader transmits once its source is ready");
	auto prepared = learner.core->step(InstallPrepared{200, 77, 1, key.leader_term, config(1).cluster, config(1).configuration, key.boundary, leader.base_membership()});
	auto install = find<PersistInstall>(prepared);
	check(install != nullptr, "the learner prepares the install");
	if (!install) { return; }
	learner.verify_replay = false;
	auto published = learner.core->step(Persisted{install->token});
	auto activate = find<ActivateInstall>(published);
	auto completed = activate ? learner.core->step(InstallActivated{activate->token}) : Actions{};
	check(find<InstallCompleted>(completed) != nullptr, "the learner activates the install");
	cluster.consume(1, leader.step(Receive{6, SnapshotResponse{learner.core->term(), key, SnapshotReply::Installed}})); settle();
	check(find_member(learner.core->membership(), 5) && find_member(learner.core->membership(), 6), "the installed learner holds the membership in force");
	check(leader.progress(6) == leader.last_index(), "the learner catches up by install, then by append");
	// Promote the learner in place of voter 3; the core removes 3 once the promotion commits.
	Membership promoted = leader.membership();
	for (auto& x : promoted.members) { if (x.incarnation == 6) { x.role = R::Voter; } }
	promoted.leaving = 3;
	cluster.consume(1, leader.step(ChangeMembership{104, promoted})); settle(); settle();
	const auto& now_in = leader.committed_membership();
	check(votes_in(now_in, 6) && !find_member(now_in, 3) && voter_count(now_in) == 3, "the learner is promoted and the replaced voter removed");
}

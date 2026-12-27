// Core's portable snapshots: descriptors, installation, timeouts and the sender's correlation, pacing, retries and fan-out
#include "consensus_test_support.h"

using namespace consensus_test_detail;

void portable_snapshot_descriptors() {
	auto fixed = config(1); SnapshotPolicy policy{fixed.cluster, fixed.configuration, 7, 4096};
	SnapshotDescriptor descriptor{fixed.cluster, fixed.configuration, 7, 42, 3, 9, kronuz::journal::crc32c("123456789")};
	check(descriptor.application_crc32c == 0xe3069283u && kronuz::journal::crc32c("") == 0, "portable payload checksum uses standard CRC32C vectors");
	auto bytes = encode_snapshot(descriptor, policy);
	check(bytes.size() == 72 && bytes.substr(0, 8) == "RFTSNP01" && decode_snapshot(bytes, policy) == descriptor, "portable snapshot has exact versioned framing and round trips");
	// RFTSNP02 carries the base membership; a reader before it rejects the magic.
	{
		auto with = descriptor;
		with.membership = Membership{{{1, 1, MemberRole::Voter}, {2, 2, MemberRole::Voter}, {5, 9, MemberRole::Learner}}, 6, 0};
		auto v2 = encode_snapshot(with, policy);
		check(v2.substr(0, 8) == "RFTSNP02" && decode_snapshot(v2, policy) == with, "a snapshot descriptor carries its base membership");
		bool truncated = true;
		for (std::size_t size = 0; size < v2.size(); ++size) { truncated &= throws([&] { (void)decode_snapshot(std::string_view(v2).substr(0, size), policy); }); }
		check(truncated && throws([&] { (void)decode_snapshot(v2 + "x", policy); }), "a truncated or padded RFTSNP02 is corruption");
	}
	check(static_cast<unsigned char>(bytes[40]) == 7 && static_cast<unsigned char>(bytes[44]) == 42 && static_cast<unsigned char>(bytes[52]) == 3 && static_cast<unsigned char>(bytes[60]) == 9, "portable scalar fields use fixed little-endian offsets");
	auto wide = descriptor; auto wide_policy = policy;
	wide_policy.application_format = wide.application_format = 0x01020304u;
	wide.through = 0x0102030405060708ull; wide.term = 0x1112131415161718ull;
	wide_policy.maximum_application_bytes = wide.application_bytes = 0x2122232425262728ull;
	wide.application_crc32c = 0x31323334u;
	auto wide_bytes = encode_snapshot(wide, wide_policy);
	check(wide_bytes.substr(40) == std::string_view("\x04\x03\x02\x01\x08\x07\x06\x05\x04\x03\x02\x01\x18\x17\x16\x15\x14\x13\x12\x11\x28\x27\x26\x25\x24\x23\x22\x21\x34\x33\x32\x31", 32), "multi-byte scalar wire fixture is independently little endian");
	check(decode_snapshot(wide_bytes, wide_policy) == wide, "wide portable scalar fields round trip");
	for (std::size_t length = 0; length < bytes.size(); ++length) {
		check(throws([&] { decode_snapshot(std::string_view(bytes).substr(0, length), policy); }), "every truncated descriptor rejects before payload allocation");
	}
	check(throws([&] { decode_snapshot(bytes + "x", policy); }), "trailing snapshot framing rejects");
	auto unknown = bytes; unknown[7] = '2';
	check(throws([&] { decode_snapshot(unknown, policy); }), "unknown portable snapshot version rejects");
	for (std::size_t offset : {std::size_t{8}, std::size_t{24}, std::size_t{40}}) {
		auto foreign = bytes; foreign[offset] ^= 1;
		check(throws([&] { decode_snapshot(foreign, policy); }), "foreign identity or unsupported application format rejects");
	}
	auto invalid = descriptor;
	invalid.through = 0; check(throws([&] { encode_snapshot(invalid, policy); }), "zero included index rejects");
	invalid.through = std::numeric_limits<Index>::max(); check(throws([&] { encode_snapshot(invalid, policy); }), "maximum included index rejects instead of overflowing a next index");
	invalid = descriptor; invalid.term = 0; check(throws([&] { encode_snapshot(invalid, policy); }), "zero included term rejects");
	invalid = descriptor; invalid.application_bytes = 4097; check(throws([&] { encode_snapshot(invalid, policy); }), "payload length above receiver policy rejects");
	invalid.application_bytes = std::numeric_limits<std::uint64_t>::max(); check(throws([&] { encode_snapshot(invalid, policy); }), "maximum declared payload rejects without allocation");
	invalid = descriptor; invalid.application_bytes = 0;
	check(throws([&] { encode_snapshot(invalid, policy); }), "empty payload requires the empty CRC32C");
	invalid.application_crc32c = 0; check(decode_snapshot(encode_snapshot(invalid, policy), policy) == invalid, "empty application image is valid");
	invalid = descriptor; invalid.through = std::numeric_limits<Index>::max() - 1; invalid.term = std::numeric_limits<Term>::max(); invalid.application_bytes = policy.maximum_application_bytes;
	check(decode_snapshot(encode_snapshot(invalid, policy), policy) == invalid, "maximum legal index, term, and receiver length round trip");
	policy.application_format = invalid.application_format = 0;
	check(decode_snapshot(encode_snapshot(invalid, policy), policy) == invalid, "application format zero is accepted only by explicit matching policy");
	policy.maximum_application_bytes = invalid.application_bytes = std::numeric_limits<std::uint64_t>::max();
	check(decode_snapshot(encode_snapshot(invalid, policy), policy) == invalid, "explicit wide payload policy does not allocate declared application bytes");
}

void portable_snapshot_installation() {
	auto fixture = [] {
		auto state = empty(1); state.hard = {3, 2, 2};
		state.entries = {{1, 1, EntryKind::Command, "first"}, {2, 1, EntryKind::Command, "second"}, {3, 2, EntryKind::Command, "boundary"}, {4, 3, EntryKind::Command, "suffix"}};
		return state;
	};
	auto request = [] {
		auto fixed = config(1); return InstallPrepared{13, 77, 2, 3, fixed.cluster, fixed.configuration, {3, 2}};
	};
	for (bool before : {false, true}) { for (bool retain : {false, true}) { for (bool higher : {false, true}) {
		TestCore core(config(1), fixture()); auto initial = core.step(Start{});
		check(find<Committed>(initial) && find<Committed>(initial)->entries.back().index == 2, "install fixture has an outstanding committed application range");
		auto prepared = request(); prepared.leader_term += higher; if (!retain) { prepared.boundary.term = 3; }
		auto actions = core.step(prepared); auto persist = find<PersistInstall>(actions);
		check(persist && !find<ActivateInstall>(actions) && !find<InstallCompleted>(actions) && core.busy(), "prepared installation exposes persistence only");
		if (!persist) { continue; } auto token = persist->token;
		check(persist->prepared == 77 && persist->state.configuration == config(1) && persist->state.hard.term == prepared.leader_term &&
			persist->state.hard.voted_for == (higher ? std::optional<NodeId>{} : std::optional<NodeId>{2}) && persist->state.hard.commit_index == 3 &&
			persist->state.base_index == 3 && persist->state.base_term == prepared.boundary.term && persist->state.applied_index == 3 &&
			persist->state.entries.size() == (retain ? 1 : 0), "installation derives receiver identity, ballot and boundary-matched suffix");
		Recovery validator(config(1)); validator.validate_checkpoint_state(persist->state);
		check(core.step(Persisted{token + 100}).empty() && core.step(InstallActivated{token}).empty() && core.committed() == 2 && core.base_index() == 0, "wrong persistence and premature activation release no installation effects");
		check(core.step(Tick{1000, 100}).empty() && core.step(Receive{3, VoteRequest{9, 4, 3}}).empty(), "busy installation advances time without campaigning or peer processing");
		if (before) { check(core.step(Applied{2}).empty() && core.applied() == 2, "outstanding application completion remains reliable before installation persistence"); }
		auto published = core.step(Persisted{token}); auto activate = find<ActivateInstall>(published);
		check(activate && activate->token == token && activate->prepared == 77 && activate->boundary.index == 3 &&
			!find<InstallCompleted>(published) && !find<Committed>(published) && !find<Send>(published) && core.busy() && core.base_index() == 3 &&
			core.committed() == 3 && core.last_index() == (retain ? 4 : 3) && core.applied() == (before ? 2 : 0), "durable publication requests activation while isolating the transitional application cursor");
		check(core.step(Persisted{token}).empty() && core.step(Tick{1100, 100}).empty() && core.step(InstallActivated{token + 100}).empty(), "published installation cannot complete or campaign from duplicate, stale or timer events");
		auto blocked = core.step(Propose{14, "blocked"}); auto blocked_read = core.step(Read{15});
		check(find<Reject>(blocked) && find<Reject>(blocked)->reason == RejectReason::Busy && find<Reject>(blocked_read) && find<Reject>(blocked_read)->reason == RejectReason::Busy, "ordinary proposals and reads stay gated through activation");
		if (!before) { check(core.step(Applied{2}).empty() && core.applied() == 2, "outstanding application completion remains reliable after installation persistence"); }
		auto completed = core.step(InstallActivated{token}); auto success = find<InstallCompleted>(completed);
		check(success && success->request == 13 && success->prepared == 77 && success->boundary.index == 3 && !core.busy() && core.applied() == 3 && core.role() == Role::Follower, "matching activation alone publishes installation success and releases admission");
		check(core.step(InstallActivated{token}).empty() && core.step(Tick{1100, 100}).empty(), "activation resets the follower deadline and duplicates are harmless");
		Entry next{4, 3, EntryKind::Command, retain ? "suffix" : "new suffix"};
		auto resumed = core.step(Receive{2, AppendRequest{prepared.leader_term, 11, 3, prepared.boundary.term, 4, 0, {next}}});
		auto append = find<Persist>(resumed);
		check(append && append->batch.hard && append->batch.hard->commit_index == 4 && !find<Committed>(resumed), "resumed replication persists the next commitment before delivery");
		if (append) {
			auto delivered = core.step(Persisted{append->token}); auto committed = find<Committed>(delivered);
			check(committed && committed->first == 4 && committed->entries.size() == 1 && committed->entries.front() == next, "resumed application receives the retained or newly appended suffix payload");
			core.step(Applied{4}); check(core.committed() == 4 && core.applied() == 4 && core.base_index() == 3, "resumed follower durably commits and applies beyond the installed image");
		}
		auto election = campaign(core, Tick{1200, 100}); check(find<Persist>(election), "a separately admitted expired Tick may campaign after installation activation");
	} } }
	for (bool higher : {false, true}) {
		TestCore core(config(1), fixture()); core.step(Start{}); auto prepared = request(); prepared.boundary = {2, 1}; prepared.leader_term += higher;
		auto stale = core.step(prepared);
		if (higher) {
			auto hard = find<Persist>(stale); check(hard && hard->batch.hard && !find<InstallRejected>(stale) && !find<PersistInstall>(stale), "caught-up higher-term snapshot persists its receiver term before rejection");
			if (!hard) { continue; } stale = core.step(Persisted{hard->token});
		}
		auto rejected = find<InstallRejected>(stale);
		check(rejected && rejected->reason == InstallRejectReason::CaughtUp && core.base_index() == 0 && core.committed() == 2 && core.applied() == 0 &&
			core.durable_hard_state().voted_for == (higher ? std::optional<NodeId>{} : std::optional<NodeId>{2}), "caught-up images preserve application state and the proper receiver ballot");
	}
	for (unsigned invalid = 0; invalid < 12; ++invalid) {
		TestCore core(config(1), fixture()); core.step(Start{}); auto prepared = request();
		switch (invalid) {
		case 0: prepared.request = 0; break; case 1: prepared.prepared = 0; break;
		case 2: prepared.authenticated_peer = 1; break; case 3: prepared.authenticated_peer = 0; break;  // any authenticated incarnation may send (D5)
		case 4: prepared.cluster[0] ^= 1; break; case 5: prepared.configuration[0] ^= 1; break;
		case 6: prepared.leader_term = 0; break; case 7: prepared.leader_term = 2; break;
		case 8: prepared.boundary.index = 0; break; case 9: prepared.boundary.index = std::numeric_limits<Index>::max(); break;
		case 10: prepared.boundary.term = 0; break; case 11: prepared.boundary.term = 4; break;
		}
		auto actions = core.step(prepared); auto rejected = find<InstallRejected>(actions);
		check(rejected && rejected->reason == (invalid == 7 ? InstallRejectReason::StaleTerm : InstallRejectReason::Invalid) && !core.busy() && core.term() == 3 && core.committed() == 2, "invalid or stale sender context changes no receiver state");
	}
	{
		TestCore unstarted(config(1), fixture()); auto rejected = unstarted.step(request());
		check(find<InstallRejected>(rejected) && find<InstallRejected>(rejected)->reason == InstallRejectReason::Busy && !unstarted.busy(), "unstarted Core does not admit installation");
		TestCore core(config(1), fixture()); core.step(Start{}); campaign(core, Tick{100, 100}); auto term = core.term();
		auto prepared = request(); prepared.leader_term = 9; rejected = core.step(prepared);
		check(find<InstallRejected>(rejected) && find<InstallRejected>(rejected)->reason == InstallRejectReason::Busy && core.busy() && core.term() == term, "ordinary pending persistence rejects installation without observing another term");
	}
	{
		TestCore core(config(1), fixture()); core.step(Start{}); core.step(Applied{2}); auto prepared = request();
		prepared.boundary.index = std::numeric_limits<Index>::max() - 1;
		prepared.boundary.term = prepared.leader_term = std::numeric_limits<Term>::max();
		auto actions = core.step(prepared); auto persist = find<PersistInstall>(actions);
		check(persist && persist->state.entries.empty() && !persist->state.hard.voted_for, "maximum legal installed boundary and term preserve no incompatible suffix or ballot");
		if (persist) {
			auto token = persist->token; core.step(Persisted{token}); core.step(InstallActivated{token});
			check(core.last_index() == prepared.boundary.index && core.applied() == prepared.boundary.index && core.step(Tick{1000, 100}).empty() && core.role() == Role::Follower, "installed index and term exhaustion cannot wrap into a campaign");
		}
	}
	for (unsigned failure = 0; failure < 5; ++failure) {
		TestCore core(config(1), fixture()); core.step(Start{}); auto actions = core.step(request()); auto token = find<PersistInstall>(actions)->token;
		check(core.step(Failed{FailureSource::Storage, token + 100, "stale"}).empty(), "stale install storage failure cannot fence another operation");
		if (failure != 0 && failure != 4) { core.step(Persisted{token}); }
		Actions failed;
		if (failure == 0) { failed = core.step(Failed{FailureSource::Storage, token, "disk"}); }
		else if (failure == 1) { failed = core.step(InstallActivated{token}); }
		else if (failure == 2) {
			check(core.step(InstallActivationFailed{token + 100, "stale"}).empty(), "stale activation failure is ignored");
			failed = core.step(InstallActivationFailed{token, "application"});
		} else { failed = core.step(Failed{FailureSource::Application, 2, "old application"}); }
		check(find<Fenced>(failed) && core.role() == Role::Fenced && !core.busy(), "storage, early activation, activation failure and old application failure fence installation");
	}
	for (const Event& internal : std::vector<Event>{request(), InstallActivated{1}, InstallActivationFailed{1, "failure"}}) {
		check(throws([&] { plan_event(internal, false); }) && throws([&] { plan_event(internal, true); }), "trusted installation events reject through ordinary worker admission");
	}
}

void snapshot_timeout_retries() {
	auto state = empty(1); state.hard = HardState{1, 1, 2}; state.base_index = state.applied_index = 2; state.base_term = 1; state.entries = {{3, 1, EntryKind::Command, "tail"}};
	TestCore core(config(1), state, {}, patient()); auto election = elect_checkpoint_fixture(core); auto first = append_to(election, 2); if (!first) { throw std::runtime_error("snapshot retry fixture flight"); }
	auto needed = core.step(Receive{2, AppendResponse{2, first->rpc, false, 0, 1, 0}}); check(find<SnapshotNeeded>(needed), "snapshot timeout fixture requests missing history");
	core.step(Tick{60100, 100}); auto retry = core.step(Tick{60140, 100}); auto probe = append_to(retry, 2);
	check(probe && probe->previous == 2, "expired snapshot request retries through a fresh ordinary prefix probe");
	if (probe) { auto replacement = core.step(Receive{2, AppendResponse{2, probe->rpc, false, 0, 1, 0}}); check(find<SnapshotNeeded>(replacement), "an empty peer after timeout receives another snapshot request"); }
}

namespace {
struct SnapshotSenderFixture {
	// With `learner`, node 4 joins voters 1-3 as a learner at the base.
	static RecoveredState state(bool learner = false) {
		auto result = empty(1); result.hard = {1, 1, 2}; result.base_index = result.applied_index = 2; result.base_term = 1; result.entries = {{3, 1, EntryKind::Command, "tail"}};
		if (learner) { result.membership = Membership{{{1, 1}, {2, 2}, {3, 3}, {4, 4, MemberRole::Learner}}, 5}; }
		return result;
	}
	TestCore core; SnapshotKey key{}; Actions requested, election;
	explicit SnapshotSenderFixture(Timing timing = patient(), bool learner = false) : core(config(1), state(learner), {}, timing) {
		election = elect_checkpoint_fixture(core); auto first = append_to(election, 2); if (!first) { throw std::runtime_error("sender fixture initial data flight"); }
		requested = core.step(Receive{2, AppendResponse{2, first->rpc, false, 0, 1, 0}}); auto needed = find<SnapshotNeeded>(requested); if (!needed) { throw std::runtime_error("sender fixture snapshot request"); } key = needed->key;
	}
	Actions ready() { return core.step(SnapshotSourceReady{2, key}); }
	Actions reply(SnapshotReply result) { return core.step(Receive{2, SnapshotResponse{core.term(), key, result}}); }
	Actions commit_healthy_peer() {
		auto request = append_to(election, 3); if (!request) { throw std::runtime_error("sender fixture healthy flight"); }
		auto response = core.step(Receive{3, AppendResponse{core.term(), request->rpc, true, request->previous + request->entries.size(), request->previous + request->entries.size() + 1, request->read_probe}});
		auto persisted = find<Persist>(response); if (!persisted) { throw std::runtime_error("sender fixture healthy commit"); }
		auto completed = core.step(Persisted{persisted->token}); core.step(Applied{4}); return completed;
	}
};
} // namespace

void snapshot_sender_correlation() {
	SnapshotSenderFixture fixture; auto& core = fixture.core;
	check(!find<SnapshotReleased>(fixture.reply(SnapshotReply::Installed)), "snapshot result before source readiness cannot complete a flight");
	for (unsigned mismatch = 0; mismatch < 4; ++mismatch) {
		auto key = fixture.key; NodeId peer = 2;
		switch (mismatch) { case 0: peer = 3; break; case 1: ++key.transfer; break; case 2: key.leader_term = 1; break; case 3: ++key.boundary.index; break; }
		check(!find<SnapshotTransmit>(core.step(SnapshotSourceReady{peer, key})), "source readiness requires exact peer, epoch, token and boundary");
	}
	check(find<SnapshotTransmit>(fixture.ready()) && !find<SnapshotTransmit>(fixture.ready()), "exact source readiness transitions once to Sending");
	for (unsigned mismatch = 0; mismatch < 5; ++mismatch) {
		auto key = fixture.key; NodeId peer = 2; Term term = 2;
		switch (mismatch) { case 0: peer = 3; break; case 1: ++key.transfer; break; case 2: key.leader_term = 1; break; case 3: ++key.boundary.index; break; case 4: term = 1; break; }
		check(!find<SnapshotReleased>(core.step(Receive{peer, SnapshotResponse{term, key, SnapshotReply::Installed}})) && core.committed() == 2, "incorrect snapshot reply correlation supplies no progress");
	}
	auto installed = fixture.reply(SnapshotReply::Installed); auto next = append_to(installed, 2);
	check(find<SnapshotReleased>(installed) && next && next->previous == 2 && core.committed() == 2 && !find<Persist>(installed), "Installed advances only its included boundary and does not commit the newer tail");
	check(!find<SnapshotReleased>(fixture.reply(SnapshotReply::Installed)), "duplicate installed response cannot complete another flight");

	SnapshotSenderFixture reads; auto healthy = reads.commit_healthy_peer(); reads.ready(); auto& reader = reads.core; reader.step(Read{80});
	if (auto request = append_to(healthy, 3)) { reader.step(Receive{3, AppendResponse{2, request->rpc, true, 4, 5, request->read_probe}}); }
	auto success = reads.reply(SnapshotReply::Installed); auto probe = append_to(success, 2);
	check(!find<ReadReady>(success) && probe && probe->read_probe, "Installed contributes no read quorum and resumes a separately correlated read probe");
	if (probe) { auto through = probe->previous + probe->entries.size(); auto result = reader.step(Receive{2, AppendResponse{2, probe->rpc, true, through, through + 1, probe->read_probe}}); check(find<ReadReady>(result), "fresh ordinary prefix verification can complete the pending quorum read"); }
}
void snapshot_sender_keepalive_pacing() {
	Timing timing = patient(); timing.rpc_timeout = 10; SnapshotSenderFixture fixture(timing, true); fixture.commit_healthy_peer(); auto& core = fixture.core; auto request = append_to(fixture.requested, 2);
	check(request && request->previous == 0 && request->previous_term == 0 && request->commit == 0 && request->read_probe == 0 && request->entries.empty(), "snapshot contact uses an empty independent genesis keepalive");
	if (!request) { return; } auto rpc = request->rpc;
	core.step(Receive{2, AppendResponse{2, rpc, true, 4, 5, 0}});
	for (unsigned repeat = 0; repeat < 10; ++repeat) {
		auto tick = core.step(Tick{100, 100}); auto read = core.step(Read{100 + repeat});
		check(!append_to(tick, 2) && !append_to(read, 2) && !find<Reject>(read), "fixed-time keepalive acknowledgment then Tick/accepted Read cannot create an immediate contact loop");
	}
	check(!append_to(core.step(Tick{110, 100}), 2), "shorter ordinary RPC timeout cannot bypass snapshot keepalive pacing");
	auto later = core.step(Tick{120, 100}); auto refreshed = append_to(later, 2);
	check(refreshed && refreshed->rpc != rpc && refreshed->previous == 0 && core.committed() == 4 && !find<ReadReady>(later), "periodic keepalive replacement is fresh and supplies neither replication nor read evidence");
	fixture.ready(); const Token probe = refreshed ? refreshed->read_probe : 0;
	check(probe != 0, "a snapshot peer's keepalive carries the pending reads' newest probe");
	for (std::uint64_t now = 140; now <= 400; now += 20) { auto actions = core.step(Tick{now, 100}); auto keepalive = append_to(actions, 2); check(keepalive && keepalive->previous == 0 && keepalive->read_probe == probe && !find<SnapshotNeeded>(actions), "source and transfer delays keep periodic contact even when replies are dropped"); if (keepalive) { rpc = keepalive->rpc; } }
	const auto ready = [](const Actions& actions) { return std::ranges::count_if(actions, [](const Action& action) { return std::holds_alternative<ReadReady>(action); }); };
	auto learner = append_to(fixture.election, 4);
	check(learner && ready(core.step(Receive{4, AppendResponse{2, learner->rpc, true, learner->previous + learner->entries.size(), learner->previous + learner->entries.size() + 1, probe}})) == 0, "a learner's answer echoing the probe confirms no read (D4)");
	check(ready(core.step(Receive{2, AppendResponse{1, rpc, true, 4, 5, probe}})) == 0, "an answer of a stale term echoing the probe confirms no read");
	check(ready(core.step(Receive{2, AppendResponse{2, rpc, true, 4, 5, probe}})) == 10, "a snapshot peer's keepalive answer confirms every read admitted before it");
}
void snapshot_sender_retries_and_retention() {
	Timing timing = patient(); timing.snapshot_timeout = 300;
	for (SnapshotReply result : {SnapshotReply::CaughtUp, SnapshotReply::Rejected}) {
		SnapshotSenderFixture fixture(timing); fixture.ready(); auto released = fixture.reply(result);
		check(find<SnapshotReleased>(released) && !find<Persist>(released) && fixture.core.committed() == 2, "caught-up or rejected snapshots release without fabricated progress");
		for (unsigned repeat = 0; repeat < 10; ++repeat) { check(!find<SnapshotNeeded>(fixture.core.step(Tick{100, 100})), "fixed-time rejection cannot immediately request another image"); }
		auto retry = fixture.core.step(Tick{140, 100}); auto prefix = append_to(retry, 2);
		if (result == SnapshotReply::CaughtUp) {
			check(prefix && prefix->previous == 2 && !find<SnapshotNeeded>(retry), "CaughtUp selects fresh ordinary prefix verification without snapshot acknowledgment");
			if (prefix) { auto through = prefix->previous + prefix->entries.size(); auto commit = fixture.core.step(Receive{2, AppendResponse{2, prefix->rpc, true, through, through + 1, 0}}); check(find<Persist>(commit), "verified CaughtUp prefix can subsequently commit the replicated tail"); }
		} else { auto needed = find<SnapshotNeeded>(retry); check(needed && needed->key.transfer != fixture.key.transfer, "rejected image retries with a new transfer token after backoff"); }
	}
	SnapshotSenderFixture failure(timing); auto unavailable = failure.core.step(SnapshotTransferFailed{2, failure.key});
	check(find<SnapshotReleased>(unavailable), "source unavailability retires its exact AwaitSource flight");
	auto replacement = failure.core.step(Tick{140, 100}); auto needed = find<SnapshotNeeded>(replacement);
	check(needed && needed->key.transfer != failure.key.transfer && !find<SnapshotTransmit>(failure.ready()), "stale source completion cannot replace a fresh retry flight");

	for (bool sending : {false, true}) {
		SnapshotSenderFixture fixture(timing); fixture.commit_healthy_peer(); if (sending) { fixture.ready(); }
		auto cfg = config(1); LocalCheckpoint checkpoint{90, 70, 4, 2, cfg.cluster, cfg.configuration}; auto action = fixture.core.step(checkpoint);
		if (sending) {
			auto rejected = find<Reject>(action); check(rejected && rejected->reason == RejectReason::Busy && !find<PersistCheckpoint>(action), "active Sending preserves the suffix by rejecting compaction beyond its boundary");
			auto expired = fixture.core.step(Tick{400, 100}); check(find<SnapshotReleased>(expired), "bounded transfer timeout releases suffix retention");
			action = fixture.core.step(checkpoint); check(find<PersistCheckpoint>(action), "compaction becomes available after sending timeout");
		} else {
			auto capture = find<PersistCheckpoint>(action); check(capture, "AwaitSource permits local checkpoint advancement");
			if (capture) { auto published = fixture.core.step(Persisted{capture->token}); check(find<SnapshotReleased>(published) && !find<SnapshotTransmit>(fixture.ready()), "changed base invalidates old source readiness and retires its request"); }
		}
	}
}

void snapshot_sender_lost_ack_and_terms() {
	SnapshotSenderFixture lost; lost.ready(); auto failure = lost.core.step(SnapshotTransferFailed{2, lost.key});
	check(find<SnapshotReleased>(failure) && lost.core.committed() == 2 && !find<Persist>(failure) && !append_to(lost.core.step(Tick{100, 100}), 2), "lost install acknowledgment releases Sending without progress or same-time retry");
	auto retry = lost.core.step(Tick{140, 100}); auto probe = append_to(retry, 2);
	check(probe && probe->previous == 2 && !find<SnapshotNeeded>(retry), "post-send failure tries a fresh prefix before another complete image");
	if (probe) { auto through = probe->previous + probe->entries.size(); auto verified = lost.core.step(Receive{2, AppendResponse{2, probe->rpc, true, through, through + 1, 0}}); auto durable = find<Persist>(verified); check(durable && lost.core.committed() == 2, "only fresh prefix proof stages post-snapshot tail commitment"); if (durable) { lost.core.step(Persisted{durable->token}); check(lost.core.committed() == 4, "lost acknowledgment recovery commits only after owned durability completion"); } }
	for (bool obsolete : {false, true}) { for (bool fail : {false, true}) {
		SnapshotSenderFixture fixture; fixture.ready(); auto key = fixture.key; if (obsolete) { ++key.transfer; }
		auto observed = fixture.core.step(Receive{2, SnapshotResponse{3, key, SnapshotReply::Rejected}}); auto persist = find<Persist>(observed);
		check(persist && !find<RoleChanged>(observed) && !find<SnapshotReleased>(observed) && fixture.core.durable_hard_state().term == 2 && fixture.core.role() == Role::Follower, "valid higher durable receiver term suppresses leadership but holds dependent flight releases behind persistence");
		if (!persist) { continue; }
		if (fail) { auto fenced = fixture.core.step(Failed{FailureSource::Storage, persist->token, "injected term failure"}); check(find<Fenced>(fenced) && fixture.core.role() == Role::Fenced, "higher-term storage uncertainty fences with current or obsolete transfer tokens"); }
		else { auto completed = fixture.core.step(Persisted{persist->token}); auto released = find<SnapshotReleased>(completed); check(released && released->key == fixture.key && fixture.core.durable_hard_state().term == 3 && !fixture.core.durable_hard_state().voted_for && find<RoleChanged>(completed), "higher receiver term durably clears the ballot before exposing role and exact old-resource release"); }
	} }
	SnapshotSenderFixture malformed; malformed.ready();
	for (unsigned invalid = 0; invalid < 5; ++invalid) {
		auto key = malformed.key; SnapshotReply result = SnapshotReply::Installed; NodeId peer = 2;
		// Peer authentication is the transport's (D5); the core refuses only itself and id 0.
		switch (invalid) { case 0: key.transfer = 0; break; case 1: key.boundary.term = 3; break; case 2: result = static_cast<SnapshotReply>(99); break; case 3: peer = 0; break; case 4: peer = 1; break; }
		auto output = malformed.core.step(Receive{peer, SnapshotResponse{99, key, result}}); check(output.empty() && malformed.core.term() == 2 && malformed.core.role() == Role::Leader, "invalid response or unauthenticated member assertion cannot mutate term or flight state");
	}
	auto fenced = malformed.core.step(StorageFault{"uncertain storage"}); auto released = find<SnapshotReleased>(fenced);
	check(released && released->key == malformed.key && released->reason == SnapshotReleaseReason::Fenced && find<Fenced>(fenced), "direct fencing retires active source resources without a progress acknowledgment");
}
void snapshot_sender_receiver_contact() {
	SnapshotSenderFixture fixture; auto& leader = fixture.core; TestCore follower(config(2), empty(2)); follower.step(Tick{100, 100}); follower.step(Start{});
	auto initial = append_to(fixture.requested, 2); if (!initial) { throw std::runtime_error("contact fixture genesis keepalive"); }
	auto contact = follower.step(Receive{1, *initial}); if (auto persist = find<Persist>(contact)) { follower.step(Tick{100, 100}); follower.step(Persisted{persist->token}); }
	fixture.ready(); unsigned delivered = 1;
	for (std::uint64_t now = 120; now <= 400; now += 20) {
		auto actions = leader.step(Tick{now, 100}); follower.step(Tick{now, 100});
		if (auto request = append_to(actions, 2)) { ++delivered; auto output = follower.step(Receive{1, *request}); check(!find<Persist>(output) && follower.role() == Role::Follower && follower.term() == 2, "long transfer keepalive refreshes the actual receiver without campaigning or data progress"); }
		if (auto request = append_to(actions, 3)) {
			auto through = request->previous + request->entries.size(); auto output = leader.step(Receive{3, AppendResponse{2, request->rpc, true, through, through + 1, request->read_probe}});
			if (auto persist = find<Persist>(output)) { leader.step(Tick{now, 100}); auto completed = leader.step(Persisted{persist->token}); if (auto range = find<Committed>(completed)) { leader.step(Applied{range->entries.back().index}); } }
		}
		// Deliberately drop every receiver keepalive response.
	}
	check(delivered >= 14 && follower.committed() == 0 && follower.last_index() == 0 && leader.committed() == 4 && leader.role() == Role::Leader, "dropped contact replies neither starve healthy replication nor manufacture receiver progress");
}
void snapshot_sender_restart_clock_and_admission() {
	SnapshotSenderFixture old; old.ready(); auto recovered = SnapshotSenderFixture::state(); recovered.hard = {2, 1, 2}; recovered.entries.push_back({4, 2, EntryKind::NoOp, ""});
	TestCore restarted(config(1), recovered); auto election = elect_checkpoint_fixture(restarted); auto first = append_to(election, 2); if (!first) { throw std::runtime_error("restarted sender initial flight"); }
	auto requested = restarted.step(Receive{2, AppendResponse{3, first->rpc, false, 0, 1, 0}}); auto needed = find<SnapshotNeeded>(requested); if (!needed) { throw std::runtime_error("restarted sender snapshot request"); }
	auto key = needed->key; check(key.transfer == old.key.transfer && key.leader_term == 3 && old.key.leader_term == 2, "restart can reuse numeric transfers only under a newly persisted leader epoch"); restarted.step(SnapshotSourceReady{2, key});
	check(!find<SnapshotReleased>(restarted.step(Receive{2, SnapshotResponse{3, old.key, SnapshotReply::Installed}})), "old incarnation cannot complete a same-numbered restarted flight");
	check(find<SnapshotReleased>(restarted.step(Receive{2, SnapshotResponse{3, key, SnapshotReply::Installed}})), "restarted leader accepts its exact new epoch and transfer");

	SnapshotSenderFixture saturated; saturated.ready(); auto expired = saturated.core.step(Tick{std::numeric_limits<std::uint64_t>::max(), 100}); check(find<SnapshotReleased>(expired), "clock saturation retires an earlier transfer exactly once");
	for (unsigned repeat = 0; repeat < 10; ++repeat) { auto actions = saturated.core.step(Tick{std::numeric_limits<std::uint64_t>::max(), 100}); check(!find<SnapshotNeeded>(actions) && !append_to(actions, 2), "saturated-clock backoff cannot spin snapshot or prefix retries"); }
	for (bool busy : {false, true}) {
		auto plan = plan_event(Receive{2, SnapshotResponse{2, old.key, SnapshotReply::Installed}}, busy); check(plan.count == (busy ? 0 : 1) && (busy || (plan.appends[0].kind == kronuz::journal::AdmissionClass::Control && plan.appends[0].encoded_bytes == storage_batch_size(true, false))), "snapshot response owns one conservative control hard-state budget");
		check(throws([&] { plan_event(SnapshotSourceReady{2, old.key}, busy); }) && throws([&] { plan_event(SnapshotTransferFailed{2, old.key}, busy); }), "trusted source transitions reject ordinary Worker submission even while busy");
		auto invalid = old.key; invalid.transfer = 0; check(throws([&] { plan_event(Receive{2, SnapshotResponse{99, invalid, SnapshotReply::Installed}}, busy); }), "malformed response validates before Worker backpressure or term effects");
	}
}

void snapshot_sender_maximum_fanout() {
	auto cfg = config(1); cfg.voters.clear(); for (NodeId peer = 1; peer <= 31; ++peer) { cfg.voters.push_back(peer); }
	auto state = SnapshotSenderFixture::state(); state.configuration = cfg; Limits capacity; capacity.voters = 31;
	TestCore core(cfg, state, capacity); core.step(Start{}); auto ballot_actions = campaign(core, Tick{100, 100}); auto ballot = find<Persist>(ballot_actions); if (!ballot) { throw std::runtime_error("fanout ballot"); } core.step(Persisted{ballot->token});
	Actions traffic;
	for (NodeId voter = 2; voter <= 16; ++voter) { auto actions = core.step(Receive{voter, VoteResponse{2, true}}); if (auto noop = find<Persist>(actions)) { traffic = core.step(Persisted{noop->token}); } }
	std::map<NodeId, SnapshotKey> keys;
	for (NodeId peer = 2; peer <= 31; ++peer) {
		auto append = append_to(traffic, peer); if (!append) { throw std::runtime_error("fanout data flight"); }
		auto request = core.step(Receive{peer, AppendResponse{2, append->rpc, false, 0, 1, 0}}); auto needed = find<SnapshotNeeded>(request); if (!needed) { throw std::runtime_error("fanout snapshot request"); } keys.emplace(peer, needed->key);
		check(find<SnapshotTransmit>(core.step(SnapshotSourceReady{peer, needed->key})), "maximum-voter source readiness owns one bounded flight per peer");
	}
	auto heartbeat = core.step(Tick{120, 100}); unsigned contacts = 0;
	for (const auto& action : heartbeat) { if (auto send = std::get_if<Send>(&action)) { if (auto append = std::get_if<AppendRequest>(&send->message)) { contacts += append->previous == 0 && append->commit == 0 && !append->read_probe && append->entries.empty(); } } }
	auto bound = 2 * capacity.reads + 4 * capacity.voters + 16;
	check(keys.size() == 30 && contacts == 30 && heartbeat.size() <= bound, "maximum-voter simultaneous keepalives fit the existing Worker action bound without payload");
	auto transition = core.step(Receive{2, SnapshotResponse{3, keys.at(2), SnapshotReply::Rejected}}); auto persisted = find<Persist>(transition); if (!persisted) { throw std::runtime_error("fanout higher-term persistence"); }
	auto released = core.step(Persisted{persisted->token}); unsigned count = 0;
	for (const auto& action : released) { if (auto flight = std::get_if<SnapshotReleased>(&action)) { ++count; check(flight->key == keys.at(flight->peer), "leadership loss releases each exact maximum-fanout capability"); } }
	check(count == 30 && released.size() <= bound && core.durable_hard_state().term == 3, "simultaneous source releases and role effects fit the old action bound after durable term change");
}

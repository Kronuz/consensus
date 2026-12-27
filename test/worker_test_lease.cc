// Worker's read leases: the follower batch guard, cover, slots, held chains and installs
#include "worker_test_support.h"

using namespace worker_test_detail;

// Read leases with follower batching (D15): an append held while a batch persists steps at its own
// receipt, so the vote guard runs from it. b, stamped 500, is held while a, stamped 100, persists:
// a pre-vote stamped 550 is refused, as it is with b unheld.
void follower_batch_lease_guard(bool batch) {
	SnapshotFixture::Directory directory(std::string("lease-held-") + (batch ? "batch" : "plain"));
	auto io = std::make_shared<FaultIO>(directory.path);
	WorkerLimits scheduling{4, 1, false, false};
	scheduling.follower_batch_bytes = batch ? (1 << 20) : 0;
	scheduling.follower_batch_entries = batch ? 64 : 0;
	const Timing lease{20, 40, 100, 200, 60000, false, 10000};
	Worker worker(io, SnapshotFixture::fixed(), SnapshotFixture::quota(), limits(), lease, scheduling);
	kronuz::journal::Identity identity{}; identity[0] = 'B'; worker.create(identity);
	for (unsigned turn = 0; turn < 100 && !worker.ready(); ++turn) { worker.run_one({0, 100}); if (auto job = worker.take_io_operation()) { kronuz::journal::drive_synchronously(*job); } }
	worker.try_submit(Start{});
	std::set<Token> answered; std::optional<bool> granted;
	auto drain = [&] {
		for (const auto& action : worker.take_actions()) {
			if (auto send = std::get_if<Send>(&action)) {
				if (auto r = std::get_if<AppendResponse>(&send->message); r && r->success) { answered.insert(r->rpc); }
				if (auto r = std::get_if<PreVoteResponse>(&send->message)) { granted = r->granted; }
			}
			if (auto range = std::get_if<Committed>(&action)) { worker.applied({range->entries.back().index}); }
		}
	};
	drain();
	Receive a{2, AppendRequest{1, 41, 0, 0, 0, 0, {{1, 1, EntryKind::Command, "a"}}}, {}, 100};
	Receive b{2, AppendRequest{1, 42, 1, 1, 0, 0, {{2, 1, EntryKind::Command, "b"}}}, {}, 500};
	const std::string mode = batch ? "batched" : "unbatched";
	check(worker.try_submit(a) == SubmitResult::Accepted && worker.busy(), mode + ": the first append persists");
	for (unsigned turn = 0; turn < 100 && worker.try_submit(b) != SubmitResult::Accepted; ++turn) { worker.run_one({100, 100}); drain(); }
	for (unsigned turn = 0; turn < 100 && (answered.size() < 2 || worker.busy()); ++turn) { worker.run_one({100, 100}); drain(); }
	check(answered == std::set<Token>{41, 42}, mode + ": both appends answered");
	Receive prevote{3, PreVoteRequest{2, 2, 1}, {}, 550};
	for (unsigned turn = 0; turn < 100 && worker.try_submit(prevote) != SubmitResult::Accepted; ++turn) { worker.run_one({100, 100}); drain(); }
	for (unsigned turn = 0; turn < 20 && !granted; ++turn) { worker.run_one({100, 100}); drain(); }
	check(granted && !*granted, mode + ": the append stamped 500 guards a pre-vote stamped 550: " + (granted ? (*granted ? "granted" : "refused") : "unanswered"));
}

// Read leases without follower batching: a held append gives way to any later append of its term
// from its leader, covering it or not (the held one, never stepped whole, is a message lost, resent
// after rpc_timeout), so the link reads on; a frame of another term or kind waits with the host
// (docs/mechanisms/read-lease.md, "The lease step").
void lease_cover() {
	SnapshotFixture::Directory directory("lease-cover");
	auto io = std::make_shared<FaultIO>(directory.path);
	const Timing lease{20, 40, 100, 200, 60000, false, 10000};
	Worker worker(io, SnapshotFixture::fixed(), SnapshotFixture::quota(), limits(), lease, WorkerLimits{4, 1, false, false});
	kronuz::journal::Identity identity{}; identity[0] = 'C'; worker.create(identity);
	for (unsigned turn = 0; turn < 100 && !worker.ready(); ++turn) { worker.run_one({0, 100}); if (auto job = worker.take_io_operation()) { kronuz::journal::drive_synchronously(*job); } }
	worker.try_submit(Start{});
	std::map<Token, Index> answered;  // rpc -> the highest index a success acknowledged
	std::set<Token> refused;  // rpcs answered with a refusal
	auto drain = [&] {
		for (const auto& action : worker.take_actions()) {
			if (auto send = std::get_if<Send>(&action)) {
				if (auto r = std::get_if<AppendResponse>(&send->message)) {
					if (r->success) { answered[r->rpc] = std::max(answered[r->rpc], r->matched); } else { refused.insert(r->rpc); }
				}
			}
			if (auto range = std::get_if<Committed>(&action)) { worker.applied({range->entries.back().index}); }
		}
	};
	auto settle = [&] { for (unsigned turn = 0; turn < 100; ++turn) { worker.run_one({100, 100}); drain(); } };
	auto submit = [&](Receive receive) { Event event = std::move(receive); const auto result = worker.try_submit_retained(event); drain(); return result; };
	auto entry = [](Index i, const char* p) { return Entry{i, 1, EntryKind::Command, p}; };
	drain();
	check(submit(Receive{2, AppendRequest{1, 41, 0, 0, 0, 0, {entry(1, "a")}}, {}, 100}) == SubmitResult::Accepted, "cover: entry 1 is taken");
	settle();
	check(!worker.busy() && answered[41] == 1, "cover: entry 1 and term 1 are durable");
	check(submit(Receive{2, AppendRequest{1, 42, 1, 1, 1, 0, {entry(2, "b")}}, {}, 200}) == SubmitResult::Accepted && worker.busy(), "cover: entry 2 persists");
	check(submit(Receive{2, AppendRequest{1, 43, 2, 1, 2, 0, {}}, {}, 210}) == SubmitResult::Accepted, "cover: a heartbeat with commit 2 to learn is held");
	check(submit(Receive{2, AppendRequest{1, 44, 2, 1, 2, 0, {entry(3, "c")}}, {}, 220}) == SubmitResult::Accepted, "cover: the next append, which covers it, takes its place");
	check(answered[43] == 1 && answered[44] == 1, "cover: both were answered at arrival for the durable 1: " + std::to_string(answered[43]) + ", " + std::to_string(answered[44]));
	settle();
	check(!worker.busy() && worker.last_index() == 3 && answered[44] == 3 && answered[43] == 1,
		"cover: the covering append steps whole, the heartbeat it replaced never: last " + std::to_string(worker.last_index()) + ", answers " + std::to_string(answered[44]) + ", " + std::to_string(answered[43]));
	check(worker.committed() == 2, "cover: the commit the heartbeat taught is learned from its replacement: " + std::to_string(worker.committed()));
	// A later append that does not cover the held one replaces it too: the held one is lost.
	check(submit(Receive{2, AppendRequest{1, 46, 3, 1, 2, 0, {entry(4, "d")}}, {}, 300}) == SubmitResult::Accepted, "replace: entry 4 is taken");
	for (unsigned turn = 0; turn < 8 && !worker.busy(); ++turn) { worker.run_one({100, 100}); drain(); }  // held while maintenance is owed
	check(worker.busy() && worker.last_index() == 4, "replace: entry 4 persists");
	check(submit(Receive{2, AppendRequest{1, 47, 4, 1, 3, 0, {}}, {}, 310}) == SubmitResult::Accepted && answered[47] == 3, "replace: a heartbeat with commit 3 to learn is answered 3 and held: " + std::to_string(answered[47]));
	check(submit(Receive{2, AppendRequest{1, 48, 5, 1, 2, 0, {entry(6, "f")}}, {}, 320}) == SubmitResult::Accepted && !answered.count(48) && !refused.count(48),
		"replace: an append past it, covering nothing and teaching less, takes its place unanswered");
	settle();
	check(!worker.busy() && worker.last_index() == 4 && answered[46] == 4 && refused.count(48) && answered[47] == 3 && worker.committed() == 2,
		"replace: entry 4 is durable, the replacement steps whole and is refused past the log, the heartbeat it replaced never steps: last " + std::to_string(worker.last_index()) +
		", committed " + std::to_string(worker.committed()));
	check(submit(Receive{2, AppendRequest{1, 50, 4, 1, 3, 0, {}}, {}, 330}) == SubmitResult::Accepted, "replace: the leader's resend is taken");
	settle();
	check(worker.committed() == 3 && answered[50] == 4, "replace: the resend teaches commit 3: " + std::to_string(worker.committed()));
	// Another term: 2, re-elected in term 2, sends a heartbeat that replaces its held term-1 one.
	check(submit(Receive{2, AppendRequest{1, 51, 4, 1, 3, 0, {entry(5, "e")}}, {}, 400}) == SubmitResult::Accepted, "another term: entry 5 is taken");
	for (unsigned turn = 0; turn < 8 && !worker.busy(); ++turn) { worker.run_one({100, 100}); drain(); }
	check(worker.busy() && worker.last_index() == 5, "another term: entry 5 persists");
	check(submit(Receive{2, AppendRequest{1, 52, 5, 1, 4, 0, {}}, {}, 410}) == SubmitResult::Accepted && answered[52] == 4, "another term: a heartbeat with commit 4 to learn is answered 4 and held: " + std::to_string(answered[52]));
	check(submit(Receive{2, AppendRequest{2, 53, 5, 1, 4, 0, {}}, {}, 420}) == SubmitResult::Accepted && !answered.count(53) && !refused.count(53),
		"another term: a term-2 heartbeat, no lease part in a term not yet durable, takes its place unanswered");
	settle();
	check(worker.term() == 2 && answered[53] == 5 && answered[52] == 4 && worker.committed() == 4,
		"another term: it steps whole in term 2, answered 5, commit 4 learned; the one it replaced never steps: term " + std::to_string(worker.term()) + ", answers " +
		std::to_string(answered[53]) + ", " + std::to_string(answered[52]) + ", committed " + std::to_string(worker.committed()));
}

namespace {
// A Worker on faultfs whose storage operations the test finishes, or holds while `hold`.
struct SlotNode {
	SnapshotFixture::Directory directory;
	std::shared_ptr<FaultIO> io;
	Worker worker;
	std::shared_ptr<kronuz::journal::IOOperation> job;
	bool hold = false;
	std::function<bool(const std::shared_ptr<kronuz::journal::IOOperation>&)> hold_if;  // holds the operations it names too
	std::uint64_t now = 100;
	std::map<Token, std::vector<AppendResponse>> answered;  // each rpc's answers, in order
	std::optional<bool> granted;  // the last pre-vote answered
	std::vector<std::pair<NodeId, AppendRequest>> sent;
	std::vector<ReadIndexRequest> read_requests;  // its forwarded reads
	std::vector<std::pair<NodeId, ReadIndexResponse>> read_answers;  // a leader's answers to forwarded reads
	std::map<RequestId, Index> ready;  // ReadReady
	std::map<RequestId, RejectReason> rejected;
	std::vector<Receive> responses;  // the peers' answers to what it sent, while `respond`
	bool respond = false, respond_entries = true;  // answer appends with entries too
	SlotNode(std::string name, std::size_t burst, const Timing& timing, std::size_t batch_bytes = 0)
		: directory(std::move(name)), io(std::make_shared<FaultIO>(directory.path)),
		  worker(io, SnapshotFixture::fixed(), SnapshotFixture::quota(), limits(), timing, WorkerLimits{burst, 1, false, true, batch_bytes, batch_bytes ? 64u : 0u}) {
		kronuz::journal::Identity identity{}; identity[0] = 'S'; worker.create(identity);
		for (unsigned t = 0; t < 100 && !worker.ready(); ++t) { turn(); }
		worker.try_submit(Start{11}); drain();
	}
	void drain() {
		Index committed = 0;
		for (const auto& action : worker.take_actions()) {
			if (auto range = std::get_if<Committed>(&action)) { committed = range->entries.back().index; }
			if (auto r = std::get_if<ReadReady>(&action)) { ready[r->request] = r->index; }
			if (auto r = std::get_if<Reject>(&action)) { rejected[r->request] = r->reason; }
			auto send = std::get_if<Send>(&action);
			if (!send) { continue; }
			if (auto r = std::get_if<AppendResponse>(&send->message)) { answered[r->rpc].push_back(*r); }
			if (auto r = std::get_if<PreVoteResponse>(&send->message)) { granted = r->granted; }
			if (auto r = std::get_if<AppendRequest>(&send->message)) { sent.emplace_back(send->peer, *r); }
			if (auto r = std::get_if<ReadIndexRequest>(&send->message)) { read_requests.push_back(*r); }
			if (auto r = std::get_if<ReadIndexResponse>(&send->message)) { read_answers.emplace_back(send->peer, *r); }
			if (!respond) { continue; }
			if (auto pre = std::get_if<PreVoteRequest>(&send->message)) { responses.push_back(Receive{send->peer, PreVoteResponse{pre->term - 1, pre->term, true}, {}, now}); }
			if (auto vote = std::get_if<VoteRequest>(&send->message)) { responses.push_back(Receive{send->peer, VoteResponse{vote->term, true}, {}, now}); }
			if (auto a = std::get_if<AppendRequest>(&send->message); a && (respond_entries || a->entries.empty())) {
				const auto matched = a->previous + a->entries.size();
				responses.push_back(Receive{send->peer, AppendResponse{a->term, a->rpc, true, matched, matched + 1, a->read_probe, std::nullopt, a->start}, {}, now});
			}
		}
		if (committed) { worker.applied({committed}); }
	}
	// Finishes the operation outstanding unless held, submits the peers' answers, runs one turn and
	// takes the operation it started.
	TurnResult turn() {
		if (!job) { job = worker.take_io_operation(); }
		if (job && !hold && !(hold_if && hold_if(job))) { kronuz::journal::drive_synchronously(*job); job.reset(); }
		std::vector<Receive> refused;
		for (auto& answer : std::exchange(responses, {})) {
			Event event = answer;
			if (worker.try_submit_retained(event) != SubmitResult::Accepted) { refused.push_back(std::move(answer)); }
		}
		drain();
		responses.insert(responses.begin(), refused.begin(), refused.end());
		const auto result = worker.run_one({now, 100}); drain();
		if (!job) { job = worker.take_io_operation(); }
		return result;
	}
	// Runs until nothing is outstanding or runnable.
	void settle() {
		hold = false;
		for (unsigned t = 0; t < 200; ++t) { turn(); if (!job && !worker.busy() && !worker.runnable() && responses.empty()) { break; } }
	}
	SubmitResult submit(NodeId from, Message message, std::uint64_t at) {
		Event event = Receive{from, std::move(message), {}, at};
		const auto result = worker.try_submit_retained(event); drain(); return result;
	}
	// The newest answer to `rpc`: its matched index, "a refusal", or "none".
	std::string last(Token rpc) {
		const auto& all = answered[rpc];
		return all.empty() ? std::string("none") : all.back().success ? std::to_string(all.back().matched) : std::string("a refusal");
	}
};
} // namespace

// Read leases: the Worker's one rule by value (docs/mechanisms/read-lease.md, "The lease step").
// A frame it cannot step now has its lease part stepped at once (one needing no storage whole); a
// done one is Accepted; any other takes its sender's slot, replacing the frame there. The slot holds
// while the Worker waits on its own storage with the Core idle, while a checkpoint prepares or holds
// the Core with its capture, not only while the Core persists; only a done frame passes a held one
// on its link; a held frame waits while the Worker's output does, and steps whole once the Worker
// can; a leader holds answers the same way; a compacted follower's keepalive is done; a leader owing
// its checkpoint's cutover keeps its keepalives.
void lease_slot() {
	const Timing lease{20, 40, 100, 200, 60000, false, 10000};
	const auto entry = [](Index i, const char* p) { return Entry{i, 1, EntryKind::Command, p}; };
	{
		SlotNode a("lease-slot-storage", 16, lease);
		check(a.submit(2, AppendRequest{1, 41, 0, 0, 0, 0, {entry(1, "a")}}, 100) == SubmitResult::Accepted, "slot, storage: entry 1 is taken");
		a.settle();
		check(!a.worker.busy() && a.last(41) == "1", "slot, storage: entry 1 and term 1 are durable");
		a.hold = true;
		for (unsigned t = 0; t < 64 && !(a.job && !a.worker.busy()); ++t) { a.turn(); }
		check(a.job && !a.worker.busy(), "slot, storage: a maintenance operation is outstanding, the Core idle");
		check(a.submit(2, AppendRequest{1, 50, 0, 0, 0, 0, {}}, 200) == SubmitResult::Accepted && a.last(50) == "0", "slot, storage: a keepalive is answered 0 and done: " + a.last(50));
		check(a.submit(2, AppendRequest{1, 51, 1, 1, 1, 0, {entry(2, "b")}}, 210) == SubmitResult::Accepted && a.last(51) == "1", "slot, storage: an append adding 2 is answered 1 and held: " + a.last(51));
		check(!a.worker.busy() && a.worker.last_index() == 1, "slot, storage: the held append waits while the Worker does");
		check(a.submit(2, AppendRequest{1, 52, 0, 0, 0, 0, {}}, 220) == SubmitResult::Accepted && a.last(52) == "0", "slot, storage: a keepalive behind it is answered and done: " + a.last(52));
		check(a.submit(2, AppendRequest{1, 53, 2, 1, 1, 0, {entry(3, "c")}}, 230) == SubmitResult::Accepted && a.last(53) == "none",
			"slot, storage: an append past it, covering nothing, takes its place unanswered (past the log): " + a.last(53));
		check(a.submit(3, PreVoteRequest{2, 5, 1}, 240) == SubmitResult::Accepted && a.granted && !*a.granted,
			"slot, storage: a pre-vote, which needs no storage, is stepped whole at once: refused by the vote guard, done");
		a.hold = false;
		for (unsigned t = 0; t < 200 && a.last(53) == "none"; ++t) { a.turn(); }
		check(a.last(53) == "a refusal" && a.last(51) == "1" && a.answered[51].size() == 1 && a.worker.last_index() == 1,
			"slot, storage: once the operation ends the replacement steps whole, refused past the log; the append it replaced never steps: " + a.last(53) + ", " + a.last(51));
		check(a.submit(2, AppendRequest{1, 54, 1, 1, 1, 0, {entry(2, "b")}}, 250) == SubmitResult::Accepted, "slot, storage: the leader's resend of 2 is taken");
		a.settle();
		check(a.submit(2, AppendRequest{1, 55, 2, 1, 1, 0, {entry(3, "c")}}, 260) == SubmitResult::Accepted, "slot, storage: and its resend of 3");
		a.settle();
		check(a.last(54) == "2" && a.last(55) == "3" && a.worker.last_index() == 3, "slot, storage: entries 2 and 3 are durable: " + a.last(54) + ", " + a.last(55));
	}
	{
		SlotNode b("lease-slot-batch", 1048576, lease);
		check(b.submit(2, AppendRequest{1, 41, 0, 0, 0, 0, {entry(1, "a")}}, 100) == SubmitResult::Accepted, "slot, own batch: entry 1 is taken");
		b.settle();
		b.hold = true;
		check(b.submit(2, AppendRequest{1, 42, 1, 1, 1, 0, {entry(2, "b")}}, 200) == SubmitResult::Accepted && b.last(42) == "1", "slot, own batch: entry 2 is stepped, answered 1 at once: " + b.last(42));
		b.turn();
		check(b.worker.busy() && b.job, "slot, own batch: entry 2 persists (D 1)");
		check(b.submit(2, AppendRequest{1, 43, 2, 1, 1, 0, {}}, 210) == SubmitResult::Accepted && b.last(43) == "1", "slot, own batch: a heartbeat verifying 2, past D, is answered 1 and held: " + b.last(43));
		check(b.submit(2, AppendRequest{1, 44, 1, 1, 2, 0, {entry(2, "b")}}, 220) == SubmitResult::Accepted && b.last(44) == "1", "slot, own batch: a resend of 2 with commit 2 covers it, answered 1: " + b.last(44));
		check(b.submit(2, AppendRequest{1, 45, 0, 0, 0, 0, {}}, 230) == SubmitResult::Accepted && b.last(45) == "0", "slot, own batch: a keepalive is answered and done: " + b.last(45));
		check(b.submit(2, AppendRequest{1, 46, 2, 1, 2, 0, {entry(3, "c")}}, 240) == SubmitResult::Accepted && b.last(46) == "1",
			"slot, own batch: an append adding 3, covering nothing, is answered 1 and takes the resend's place: " + b.last(46));
		kronuz::journal::drive_synchronously(*b.job); b.job.reset();
		b.worker.run_one({100, 100}); b.worker.run_one({100, 100});  // the persist's end, then its completion: output the host has not taken
		check(!b.worker.runnable(), "slot, own batch: the held append waits while the Worker's output waits for its host");
		b.drain();
		check(b.worker.runnable(), "slot, own batch: then it is the Worker's work");
		b.settle();
		check(b.last(42) == "2" && b.last(46) == "3" && b.answered[44].size() == 1 && b.answered[43].size() == 1,
			"slot, own batch: 2's whole answer after its persist, the append holding the slot stepped whole, the resend and heartbeat it replaced never: " + b.last(42) + ", " +
			b.last(46) + ", " + std::to_string(b.answered[44].size()) + ", " + std::to_string(b.answered[43].size()));
		check(b.worker.committed() == 2 && b.worker.last_index() == 3, "slot, own batch: entry 3 is durable and commit 2 learned: " + std::to_string(b.worker.committed()));
		b.hold = true;
		check(b.submit(2, AppendRequest{1, 47, 3, 1, 3, 0, {}}, 300) == SubmitResult::Accepted && b.last(47) == "3", "slot, commit: a heartbeat teaching commit 3 is stepped, answered 3: " + b.last(47));
		b.turn();
		check(b.worker.busy() && b.job && b.worker.last_index() == 3, "slot, commit: commit 3 persists, the log unchanged (D 3)");
		check(b.submit(2, AppendRequest{1, 48, 2, 1, 3, 0, {entry(3, "c")}}, 310) == SubmitResult::Accepted && b.last(48) == "3", "slot, commit: entries present are answered 3 and done: " + b.last(48));
		check(b.submit(2, AppendRequest{1, 49, 3, 1, 3, 0, {entry(4, "d")}}, 320) == SubmitResult::Accepted && b.last(49) == "3", "slot, commit: an append adding 4 takes the slot the done one left, answered 3: " + b.last(49));
		kronuz::journal::drive_synchronously(*b.job); b.job.reset();
		b.worker.run_one({100, 100}); b.worker.run_one({100, 100}); b.drain();
		b.worker.run_one({100, 100}); b.drain();  // the application the commit allowed
		check(!b.worker.busy() && b.worker.last_index() == 3 && b.worker.runnable(), "slot, link: the Worker is idle, 4 still held");
		check(b.submit(2, TimeoutNow{1, 3, 9}, 325) == SubmitResult::Accepted, "slot, link: a TimeoutNow from its sender takes the held append's place");
		check(b.submit(2, AppendRequest{1, 50, 3, 1, 3, 0, {entry(4, "d")}}, 330) == SubmitResult::Accepted && b.last(50) == "3",
			"slot, link: a resend of 4 does not pass the held TimeoutNow: it takes its place, answered 3 at arrival: " + b.last(50));
		check(b.submit(2, AppendRequest{1, 51, 0, 0, 0, 0, {}}, 340) == SubmitResult::Accepted && b.last(51) == "0", "slot, link: a keepalive passes it, answered and done: " + b.last(51));
		b.settle();
		check(b.last(50) == "4" && b.answered[49].size() == 1 && b.answered[48].size() == 1, "slot, commit: the held resend steps whole, the append it replaced and the done one never again: " +
			b.last(50) + ", " + std::to_string(b.answered[49].size()) + ", " + std::to_string(b.answered[48].size()));
		check(b.worker.role() == Role::Follower && b.worker.term() == 1, "slot, link: the TimeoutNow it replaced never steps: no campaign, term " + std::to_string(b.worker.term()));
		check(b.submit(2, AppendRequest{1, 52, 4, 1, 3, 0, {entry(5, "e")}}, 350) == SubmitResult::Accepted, "slot, link: the next append is taken");
		b.settle();
		check(b.last(52) == "5", "slot: entry 5 is durable: " + b.last(52));
	}
	{
		SlotNode l("lease-slot-leader", 1048576, lease);
		l.respond = true;
		for (unsigned t = 0; t < 400 && (l.worker.role() != Role::Leader || l.worker.applied_index() < 1); ++t) { l.now += 5; l.turn(); }
		check(l.worker.role() == Role::Leader && l.worker.applied_index() >= 1, "slot, leader: 1 leads with its term's entry applied: role " + std::to_string(int(l.worker.role())) +
			", term " + std::to_string(l.worker.term()) + ", applied " + std::to_string(l.worker.applied_index()));
		for (unsigned t = 0; t < 40; ++t) { l.now += 5; l.turn(); }  // a lease from answered heartbeats
		l.respond_entries = false; l.sent.clear(); l.now += 5;  // its peers answer heartbeats only; x's flights leave after every one
		check(l.worker.try_submit(Propose{1, "x"}) == SubmitResult::Accepted, "slot, leader: x is proposed");
		const auto flight = [&](NodeId peer, Index last) -> std::optional<AppendRequest> {
			for (const auto& [to, r] : l.sent) { if (to == peer && !r.entries.empty() && r.entries.back().index == last) { return r; } }
			return std::nullopt;
		};
		Index x = 0;
		for (unsigned t = 0; t < 20 && !(x && flight(2, x) && flight(3, x)); ++t) { l.turn(); x = l.worker.last_index(); }
		const auto f2 = flight(2, x), f3 = flight(3, x);
		check(f2 && f3, "slot, leader: x persists and its flights go to 2 and 3");
		if (!f2 || !f3) { return; }
		l.hold = true;
		check(l.worker.try_submit(Propose{2, "y"}) == SubmitResult::Accepted, "slot, leader: y is proposed");
		for (unsigned t = 0; t < 4 && !l.job; ++t) { l.turn(); }
		check(l.worker.busy() && l.job && l.worker.last_index() == x + 1, "slot, leader: y persists while x's flights are out");
		const auto answer = [&](NodeId from, const AppendRequest& r, bool success, Index matched) {
			return l.submit(from, AppendResponse{r.term, r.rpc, success, matched, matched + 1, r.read_probe, std::nullopt, r.start}, l.now);
		};
		check(answer(2, *f2, true, x) == SubmitResult::Accepted && answer(3, *f3, true, x) == SubmitResult::Accepted, "slot, leader: both answers completing x's flights are held");
		check(l.worker.lease_until(l.worker.applied_index()) > l.now, "slot, leader: it holds its lease while y persists");
		check(l.worker.committed() < x, "slot, leader: nothing commits while y persists");
		check(answer(2, *f2, true, x) == SubmitResult::Accepted, "slot, leader: a later success replaces 2's held answer");
		check(answer(3, *f3, false, 0) == SubmitResult::Accepted, "slot, leader: a failure from 3 replaces its held success");
		check(answer(2, *f2, false, 0) == SubmitResult::Accepted && answer(2, *f2, true, x) == SubmitResult::Accepted, "slot, leader: from 2 a failure, then a success replacing it");
		check(l.submit(2, ReadIndexRequest{l.worker.term(), 5, 77}, l.now) == SubmitResult::Accepted, "slot, leader: 2's read index request, which needs no storage, is stepped whole, done");
		check(l.read_answers.empty(), "slot, leader: its probe waits for the persist's end");
		l.sent.clear(); l.now += 25; l.turn();
		std::optional<AppendRequest> keepalive;
		for (const auto& [to, r] : l.sent) { if (to == 2 && r.previous == 0 && r.entries.empty()) { keepalive = r; } }
		check(keepalive && l.worker.busy(), "slot, leader: it sends 2 a keepalive while y persists");
		if (keepalive) { check(answer(2, *keepalive, true, 0) == SubmitResult::Accepted, "slot, leader: the keepalive's answer is done, passing 2's held answer"); }
		// 3's failure rewinds it to x, resent at its retry (rpc_timeout).
		l.sent.clear(); l.hold = false;
		for (unsigned t = 0; t < 40 && !(l.worker.committed() >= x && flight(2, x + 1) && flight(3, x + 1)); ++t) { l.now += 5; l.turn(); }
		check(l.worker.committed() >= x, "slot, leader: once y persists 2's held success steps whole and x commits: " + std::to_string(l.worker.committed()));
		check(flight(2, x + 1) && flight(3, x + 1), "slot, leader: and y goes to 2 and 3");
		const auto from = [&](NodeId peer) { Index first = 0; for (const auto& [to, r] : l.sent) { if (to == peer && !r.entries.empty() && r.entries.back().index == x + 1) { first = r.entries.front().index; } } return first; };
		check(from(2) == x + 1 && from(3) && from(3) <= x, "slot, leader: 2's success stepped (y alone to 2), 3's failure stepped (rewound: x again to 3): " +
			std::to_string(from(2)) + ", " + std::to_string(from(3)));
		l.respond_entries = true;  // the flight carrying the read's probe is answered, resent after rpc_timeout
		for (unsigned t = 0; t < 40 && l.read_answers.empty(); ++t) { l.now += 5; l.turn(); }
		check(l.read_answers.size() == 1 && l.read_answers[0].second.token == 77 && l.read_answers[0].second.result == ReadIndexReply::Ready && l.read_answers[0].first == 2,
			"slot, leader: the read is answered Ready to 2 once a probe sent after it is acknowledged");
	}
	{
		// Burst 1: a maintenance operation starts at the turn after every completion, so the one after
		// x's commit starts with x's application owed and the Core idle.
		SlotNode m("lease-slot-maintenance", 1, lease);
		m.respond = true;
		for (unsigned t = 0; t < 800 && (m.worker.role() != Role::Leader || m.worker.applied_index() < 1); ++t) { m.now += 5; m.turn(); }
		check(m.worker.role() == Role::Leader && m.worker.applied_index() >= 1, "slot, maintenance: 1 leads with its term's entry applied");
		for (unsigned t = 0; t < 40; ++t) { m.now += 5; m.turn(); }
		const Index before = m.worker.committed();
		// Maintenance owed after every completion holds a proposal: retried as a host's writer does.
		SubmitResult proposed = SubmitResult::Busy;
		for (unsigned t = 0; t < 100 && proposed != SubmitResult::Accepted; ++t) {
			if ((proposed = m.worker.try_submit(Propose{1, "x"})) != SubmitResult::Accepted) { m.now += 1; m.turn(); }
		}
		check(proposed == SubmitResult::Accepted, "slot, maintenance: x is proposed between maintenance operations: " + std::to_string(int(proposed)));
		for (unsigned t = 0; t < 100 && !(m.worker.committed() > before && m.worker.applied_index() < m.worker.committed()); ++t) { m.now += 1; m.turn(); }
		const Index x = m.worker.committed();
		check(x > before && m.worker.applied_index() < x && !m.job, "slot, maintenance: x commits, its application owed: committed " + std::to_string(x) + ", applied " +
			std::to_string(m.worker.applied_index()) + ", operation " + std::to_string(bool(m.job)));
		m.hold = true; m.now += 1; m.turn();
		check(m.job && !m.worker.busy() && m.worker.applied_index() < x, "slot, maintenance: a maintenance operation starts first, the Core idle, x's application owed: operation " +
			std::to_string(bool(m.job)) + ", busy " + std::to_string(m.worker.busy()) + ", applied " + std::to_string(m.worker.applied_index()));
		check(m.worker.runnable(), "slot, maintenance: the owed application is the Worker's work");
		m.now += 1; m.turn();
		check(m.job && m.worker.applied_index() == x, "slot, maintenance: the Worker steps it while the operation is out: applied " + std::to_string(m.worker.applied_index()));
		const std::size_t from = m.sent.size(); std::size_t lapsed = 0;
		for (unsigned t = 0; t < 40; ++t) { m.now += 5; m.turn(); lapsed += m.worker.lease_until(m.worker.applied_index()) <= m.now; }
		std::map<NodeId, std::size_t> appends;
		for (std::size_t k = from; k < m.sent.size(); ++k) { ++appends[m.sent[k].first]; }
		check(m.job && appends[2] >= 9 && appends[3] >= 9, "slot, maintenance: it sends each peer an append each heartbeat while the operation is out: " + std::to_string(appends[2]) + ", " + std::to_string(appends[3]));
		check(lapsed == 0, "slot, maintenance: it holds its lease throughout: " + std::to_string(lapsed) + " turns without");
		m.settle();
		check(!m.job && m.worker.applied_index() == m.worker.committed(), "slot, maintenance: the operation ends and nothing is owed");
	}
	{
		// A checkpoint preparing, its operations between turns and the Core idle: a resend held while
		// its original persisted steps whole once the original completes, before the checkpoint's next
		// operation. The next flight and a keepalive behind it are answered at once.
		SlotNode p("lease-slot-checkpoint", 16, lease);
		check(p.submit(2, AppendRequest{1, 41, 0, 0, 1, 0, {entry(1, "a")}}, 100) == SubmitResult::Accepted, "slot, checkpoint: entry 1 and commit 1 are taken");
		p.settle();
		check(!p.worker.busy() && p.worker.committed() == 1 && p.worker.applied_index() == 1, "slot, checkpoint: entry 1 is durable, committed and applied");
		p.hold = true;
		check(p.submit(2, AppendRequest{1, 42, 1, 1, 1, 0, {entry(2, "b")}}, 200) == SubmitResult::Accepted && p.last(42) == "1", "slot, checkpoint: entry 2 is stepped, answered 1 at once: " + p.last(42));
		p.turn();
		check(p.worker.busy() && p.job, "slot, checkpoint: entry 2 persists (D 1)");
		check(p.submit(2, AppendRequest{1, 43, 1, 1, 1, 0, {entry(2, "b")}}, 210) == SubmitResult::Accepted && p.last(43) == "1", "slot, checkpoint: a resend of 2 is answered 1 and held: " + p.last(43));
		auto id = p.worker.reserve_checkpoint(16);
		check(bool(id), "slot, checkpoint: a checkpoint through 1 reserves its replacement");
		if (!id) { return; }
		p.worker.attach_capture(*id, {9001, 1, 1, p.worker.epoch()}); p.worker.offer_application_chunk(*id, "image", true);
		kronuz::journal::drive_synchronously(*p.job); p.job.reset();  // entry 2's persist ends
		for (unsigned t = 0; t < 16 && !(p.job && p.last(42) == "2"); ++t) { p.turn(); }
		check(p.job && !p.worker.busy() && p.worker.checkpoint_active(*id) && p.last(42) == "2" && p.answered[43].size() == 2 && p.last(43) == "2",
			"slot, checkpoint: entry 2's whole answer went, the held resend stepped whole before the checkpoint operation now outstanding with the Core idle: " + p.last(42) + ", " + p.last(43));
		const bool flight = p.submit(2, AppendRequest{1, 44, 2, 1, 1, 0, {entry(3, "c")}}, 300) == SubmitResult::Accepted;
		check(flight && p.last(44) == "2", "slot, checkpoint: the next flight is answered 2 at once: " + p.last(44));
		const bool keepalive = flight && p.submit(2, AppendRequest{1, 45, 0, 0, 0, 0, {}}, 310) == SubmitResult::Accepted;
		check(keepalive && p.last(45) == "0", "slot, checkpoint: a keepalive behind it is answered at once: " + p.last(45));
		p.settle();
		check(!p.worker.checkpoint_active(*id) && p.worker.base_index() == 1, "slot, checkpoint: the checkpoint completes: base " + std::to_string(p.worker.base_index()));
		check(p.last(44) == "3" && p.worker.last_index() == 3 && p.answered[43].size() == 2, "slot, checkpoint: the flight steps whole, the resend once: " + p.last(44));
	}
	{
		// A checkpoint's capture holds the Core from its cutover to its publication: the same.
		SlotNode q("lease-slot-capture", 16, lease);
		check(q.submit(2, AppendRequest{1, 41, 0, 0, 1, 0, {entry(1, "a")}}, 100) == SubmitResult::Accepted, "slot, capture: entry 1 and commit 1 are taken");
		q.settle();
		check(q.submit(2, AppendRequest{1, 42, 1, 1, 1, 0, {entry(2, "b")}}, 150) == SubmitResult::Accepted, "slot, capture: entry 2 is taken");
		q.settle();
		check(!q.worker.busy() && q.worker.last_index() == 2 && q.worker.committed() == 1, "slot, capture: 1..2 durable, commit 1");
		auto id = q.worker.reserve_checkpoint(16);
		check(bool(id), "slot, capture: a checkpoint through 1 reserves its replacement");
		if (!id) { return; }
		q.worker.attach_capture(*id, {9002, 1, 1, q.worker.epoch()}); q.worker.offer_application_chunk(*id, "image", true);
		for (unsigned t = 0; t < 64 && !q.worker.busy(); ++t) { q.turn(); }
		q.hold = true;
		check(q.worker.busy() && q.worker.checkpoint_active(*id) && q.worker.base_index() == 0, "slot, capture: the capture holds the Core, the checkpoint not yet published");
		check(q.submit(2, AppendRequest{1, 43, 1, 1, 2, 0, {entry(2, "b")}}, 200) == SubmitResult::Accepted && q.last(43) == "2",
			"slot, capture: a resend of 2 teaching commit 2 is answered 2 at once and held: " + q.last(43));
		const bool flight = q.submit(2, AppendRequest{1, 44, 2, 1, 2, 0, {entry(3, "c")}}, 210) == SubmitResult::Accepted;
		check(flight && q.last(44) == "2", "slot, capture: the next flight, not covering it, is answered 2 at once and takes its place: " + q.last(44));
		const bool keepalive = flight && q.submit(2, AppendRequest{1, 45, 0, 0, 0, 0, {}}, 220) == SubmitResult::Accepted;
		check(keepalive && q.last(45) == "0", "slot, capture: a keepalive behind it is answered at once: " + q.last(45));
		check(q.worker.busy() && q.worker.last_index() == 2, "slot, capture: nothing was stepped whole");
		q.settle();
		check(!q.worker.checkpoint_active(*id) && q.worker.base_index() == 1, "slot, capture: the checkpoint completes: base " + std::to_string(q.worker.base_index()));
		check(q.last(44) == "3" && q.worker.last_index() == 3 && q.worker.committed() == 2 && q.answered[43].size() == 1,
			"slot, capture: the flight steps whole and teaches commit 2, the resend it replaced never: " + q.last(44) + ", committed " + std::to_string(q.worker.committed()));
		// Compacted (base 1): a keepalive's `previous` 0 lies below the base. It is refused with the
		// base at once and done, in front of a held flight or behind one.
		q.hold = true;
		check(q.submit(2, AppendRequest{1, 46, 3, 1, 2, 0, {entry(4, "d")}}, 300) == SubmitResult::Accepted, "slot, compacted: entry 4 is stepped");
		q.turn();
		check(q.job && q.worker.base_index() == 1, "slot, compacted: an operation is outstanding (entry 4's persist, or maintenance with 4 held), base 1");
		check(q.submit(2, AppendRequest{1, 47, 0, 0, 0, 0, {}}, 310) == SubmitResult::Accepted && q.last(47) == "a refusal" && q.answered[47].back().compacted,
			"slot, compacted: a keepalive is refused with the base at once and done: " + q.last(47));
		check(q.submit(2, AppendRequest{1, 48, 3, 1, 2, 0, {entry(4, "d")}}, 320) == SubmitResult::Accepted && q.last(48) == "3", "slot, compacted: a resend of 4 is answered 3 and held: " + q.last(48));
		check(q.submit(2, AppendRequest{1, 49, 0, 0, 0, 0, {}}, 330) == SubmitResult::Accepted && q.last(49) == "a refusal", "slot, compacted: a keepalive behind it is refused at once: " + q.last(49));
		q.settle();
		check(q.last(48) == "4" && q.worker.last_index() == 4, "slot, compacted: the held resend steps whole, the keepalive done in front of it: " + q.last(48));
	}
	{
		// A follower's reads while its Worker waits on its own storage: the leader's answers need no
		// storage and are stepped whole at once, passing a held append; one of a later term is not.
		SlotNode r("lease-slot-reads", 16, lease);
		check(r.submit(2, AppendRequest{1, 41, 0, 0, 1, 0, {entry(1, "a")}}, 100) == SubmitResult::Accepted, "slot, reads: entry 1 and commit 1 are taken");
		r.settle();
		check(r.worker.committed() == 1 && r.worker.applied_index() == 1, "slot, reads: entry 1 is committed and applied");
		// Each retried while the Worker waits (maintenance due), as a host's readers do.
		for (RequestId read : {RequestId{7}, RequestId{8}}) {
			for (unsigned t = 0; t < 64 && r.worker.try_submit(Read{read}) != SubmitResult::Accepted; ++t) { r.turn(); }
		}
		r.drain();
		check(r.read_requests.size() == 2, "slot, reads: both go to the leader: " + std::to_string(r.read_requests.size()));
		if (r.read_requests.size() != 2) { return; }
		r.hold = true;
		for (unsigned t = 0; t < 64 && !(r.job && !r.worker.busy()); ++t) { r.turn(); }
		check(r.job && !r.worker.busy(), "slot, reads: a maintenance operation is outstanding, the Core idle");
		check(r.submit(2, AppendRequest{1, 51, 1, 1, 1, 0, {entry(2, "b")}}, 210) == SubmitResult::Accepted && r.last(51) == "1", "slot, reads: an append adding 2 is answered 1 and held: " + r.last(51));
		const auto& seven = r.read_requests[0];
		check(r.submit(2, ReadIndexResponse{1, seven.start, seven.token, ReadIndexReply::Ready, 1}, 220) == SubmitResult::Accepted && r.ready.count(7) && r.ready[7] == 1,
			"slot, reads: the leader's Ready for 7 is stepped whole at once: 7 ready at 1, applied");
		const auto& eight = r.read_requests[1];
		check(r.submit(2, ReadIndexResponse{1, eight.start, eight.token, ReadIndexReply::NotLeader, 0}, 230) == SubmitResult::Accepted && r.rejected.count(8) && r.rejected[8] == RejectReason::NotLeader,
			"slot, reads: its NotLeader for 8 is stepped whole at once: 8 rejected");
		check(r.worker.last_index() == 1 && r.answered[51].size() == 1, "slot, reads: the held append is still held");
		r.hold = false;
		for (unsigned t = 0; t < 200 && r.last(51) != "2"; ++t) { r.turn(); }
		check(r.last(51) == "2" && r.worker.last_index() == 2, "slot, reads: once the operation ends the held append steps whole: " + r.last(51));
		r.settle(); r.hold = true;
		for (unsigned t = 0; t < 64 && !(r.job && !r.worker.busy()); ++t) { r.turn(); }
		check(r.submit(2, AppendRequest{1, 52, 2, 1, 1, 0, {entry(3, "c")}}, 300) == SubmitResult::Accepted && r.last(52) == "2", "slot, reads: an append adding 3 is held: " + r.last(52));
		check(r.submit(2, ReadIndexResponse{2, eight.start, eight.token, ReadIndexReply::NotLeader, 0}, 310) == SubmitResult::Accepted && r.worker.term() == 1,
			"slot, reads: an answer of a later term, whose step persists the term, is not done: it takes the held append's place");
		r.settle();
		check(r.worker.term() == 2 && r.worker.last_index() == 2 && r.answered[52].size() == 1,
			"slot, reads: stepped whole it raises the term to 2; the append it replaced never steps: term " + std::to_string(r.worker.term()) + ", last " + std::to_string(r.worker.last_index()));
	}
	{
		// A leader's own checkpoint: from its application's seal to its capture a cutover is owed with
		// the Core idle, and a maintenance operation (a reclaim) is out. It sends each peer a keepalive
		// each heartbeat, drives nothing else, and holds its lease.
		SlotNode c("lease-slot-cutover", 16, lease);
		c.respond = true;
		for (unsigned t = 0; t < 800 && (c.worker.role() != Role::Leader || c.worker.applied_index() < 1); ++t) { c.now += 5; c.turn(); }
		check(c.worker.role() == Role::Leader && c.worker.applied_index() >= 1, "slot, cutover: 1 leads with its term's entry applied");
		for (unsigned t = 0; t < 40; ++t) { c.now += 5; c.turn(); }
		const Index through = c.worker.applied_index();
		auto id = c.worker.reserve_checkpoint(16);
		check(bool(id), "slot, cutover: the leader reserves a checkpoint");
		if (!id) { return; }
		c.worker.attach_capture(*id, {9004, through, *c.worker.term_at(through), c.worker.epoch()}); c.worker.offer_application_chunk(*id, "image", true);
		unsigned artifacts = 0; std::shared_ptr<kronuz::journal::IOOperation> seen;
		c.hold_if = [&](const std::shared_ptr<kronuz::journal::IOOperation>& job) {
			if (job != seen && std::dynamic_pointer_cast<kronuz::journal::StoreArtifactOperation>(job)) { ++artifacts; }
			seen = job;
			return artifacts >= 3 && std::dynamic_pointer_cast<kronuz::journal::StoreReclaim>(job) != nullptr;  // past the seal
		};
		for (unsigned t = 0; t < 200 && !(c.job && c.hold_if(c.job)); ++t) { c.now += 1; c.turn(); }
		check(c.job && c.hold_if(c.job) && !c.worker.busy() && c.worker.base_index() == 0 && c.worker.checkpoint_active(*id),
			"slot, cutover: the application is sealed, a reclaim is out, the capture not taken, the Core idle: artifacts " + std::to_string(artifacts));
		const std::size_t from = c.sent.size(); std::size_t lapsed = 0, entries = 0;
		for (unsigned t = 0; t < 40; ++t) { c.now += 5; c.turn(); lapsed += c.worker.lease_until(c.worker.applied_index()) <= c.now; }
		std::map<NodeId, std::size_t> appends;
		for (std::size_t k = from; k < c.sent.size(); ++k) { ++appends[c.sent[k].first]; entries += c.sent[k].second.entries.size(); }
		check(c.job && c.hold_if(c.job) && appends[2] >= 9 && appends[3] >= 9 && entries == 0,
			"slot, cutover: it sends each peer a keepalive each heartbeat while the reclaim is out: " + std::to_string(appends[2]) + ", " + std::to_string(appends[3]));
		check(lapsed == 0, "slot, cutover: it holds its lease throughout: " + std::to_string(lapsed) + " turns without");
		c.hold_if = nullptr; c.settle();
		check(!c.worker.checkpoint_active(*id) && c.worker.base_index() == through, "slot, cutover: the capture follows and the checkpoint completes: base " + std::to_string(c.worker.base_index()));
	}
	{
		// A leader's checkpoint preparing, its operations one per turn: answers held while the leader
		// persisted step at its first turn that can step a frame, before the next preparation
		// operation, not after the checkpoint's last.
		SlotNode g("lease-slot-preparation", 1048576, lease);
		g.respond = true;
		for (unsigned t = 0; t < 400 && (g.worker.role() != Role::Leader || g.worker.applied_index() < 1); ++t) { g.now += 5; g.turn(); }
		check(g.worker.role() == Role::Leader && g.worker.applied_index() >= 1, "slot, preparation: 1 leads with its term's entry applied");
		for (unsigned t = 0; t < 40; ++t) { g.now += 5; g.turn(); }
		g.respond_entries = false; g.sent.clear(); g.now += 5;
		check(g.worker.try_submit(Propose{1, "x"}) == SubmitResult::Accepted, "slot, preparation: x is proposed");
		const auto flight = [&](NodeId peer, Index last) -> std::optional<AppendRequest> {
			for (const auto& [to, r] : g.sent) { if (to == peer && !r.entries.empty() && r.entries.back().index == last) { return r; } }
			return std::nullopt;
		};
		Index x = 0;
		for (unsigned t = 0; t < 20 && !(x && flight(2, x) && flight(3, x)); ++t) { g.turn(); x = g.worker.last_index(); }
		const auto f2 = flight(2, x), f3 = flight(3, x);
		check(f2 && f3, "slot, preparation: x persists and its flights go to 2 and 3");
		if (!f2 || !f3) { return; }
		g.hold = true;
		check(g.worker.try_submit(Propose{2, "y"}) == SubmitResult::Accepted, "slot, preparation: y is proposed");
		for (unsigned t = 0; t < 4 && !g.job; ++t) { g.turn(); }
		check(g.worker.busy() && g.job && g.worker.last_index() == x + 1, "slot, preparation: y persists while x's flights are out");
		const auto answer = [&](NodeId from, const AppendRequest& r) {
			return g.submit(from, AppendResponse{r.term, r.rpc, true, x, x + 1, r.read_probe, std::nullopt, r.start}, g.now);
		};
		check(answer(2, *f2) == SubmitResult::Accepted && answer(3, *f3) == SubmitResult::Accepted && g.worker.committed() < x,
			"slot, preparation: both answers completing x's flights are held, x not committed");
		const Index through = g.worker.applied_index();
		auto id = g.worker.reserve_checkpoint(16);
		check(bool(id), "slot, preparation: the leader reserves a checkpoint");
		if (!id) { return; }
		g.worker.attach_capture(*id, {9005, through, *g.worker.term_at(through), g.worker.epoch()}); g.worker.offer_application_chunk(*id, "image", true);
		// The commit index when each checkpoint operation is issued.
		std::vector<Index> commits; std::shared_ptr<kronuz::journal::IOOperation> seen;
		g.hold_if = [&](const std::shared_ptr<kronuz::journal::IOOperation>& job) {
			if (job != seen && std::dynamic_pointer_cast<kronuz::journal::StoreArtifactOperation>(job)) { commits.push_back(g.worker.committed()); }
			seen = job; return false;
		};
		g.hold = false; g.respond_entries = true;
		for (unsigned t = 0; t < 40 && commits.size() < 2; ++t) { g.now += 1; g.turn(); }
		check(commits.size() == 2 && commits[1] >= x, "slot, preparation: y persists, then the held answers step and x commits before the checkpoint's second operation: commit " +
			(commits.empty() ? std::string("none") : std::to_string(commits.front())) + " at its first, " + (commits.size() < 2 ? std::string("none") : std::to_string(commits[1])) + " at its second, x " + std::to_string(x));
		g.hold_if = nullptr;
		for (unsigned t = 0; t < 200 && (g.worker.checkpoint_active(*id) || g.worker.committed() <= x); ++t) { g.now += 5; g.turn(); }
		check(!g.worker.checkpoint_active(*id) && g.worker.base_index() == through && g.worker.committed() >= x + 1,
			"slot, preparation: the checkpoint completes and y commits: base " + std::to_string(g.worker.base_index()) + ", committed " + std::to_string(g.worker.committed()));
	}
}

// D15 without leases: a follower's chain held while a checkpoint's capture holds the Core waits
// for the capture to be durable; each turn until then moves the checkpoint, none steps the chain
// only to hold it again (docs/mechanisms/read-lease.md, "How long a frame stays held").
void held_chain_capture() {
	const auto entry = [](Index i, const char* p) { return Entry{i, 1, EntryKind::Command, p}; };
	SlotNode p("held-chain-capture", 1048576, Timing{}, 1048576);
	check(p.submit(2, AppendRequest{1, 41, 0, 0, 1, 0, {entry(1, "a")}}, 100) == SubmitResult::Accepted, "held chain, capture: entry 1 and commit 1 are taken");
	p.settle();
	check(!p.worker.busy() && p.worker.applied_index() == 1, "held chain, capture: entry 1 is durable and applied");
	auto id = p.worker.reserve_checkpoint(16);
	check(bool(id), "held chain, capture: a checkpoint through 1 reserves its replacement");
	if (!id) { return; }
	p.worker.attach_capture(*id, {9006, 1, 1, p.worker.epoch()}); p.worker.offer_application_chunk(*id, "image", true);
	for (unsigned t = 0; t < 64 && !p.worker.busy(); ++t) { p.turn(); }
	check(p.worker.busy() && p.worker.checkpoint_active(*id), "held chain, capture: the capture holds the Core");
	check(p.submit(2, AppendRequest{1, 42, 1, 1, 1, 0, {entry(2, "b")}}, 200) == SubmitResult::Accepted && p.last(42) == "none" && p.worker.last_index() == 1,
		"held chain, capture: entry 2 is held unanswered: " + p.last(42));
	// A turn that reports work left (Idle, runnable) while the chain is held and the Core busy stepped nothing.
	unsigned spins = 0, turns = 0;
	for (; turns < 200 && (p.worker.checkpoint_active(*id) || p.last(42) == "none"); ++turns) {
		const bool held = p.last(42) == "none" && p.worker.busy();
		if (p.turn() == TurnResult::Idle && p.worker.runnable() && held) { ++spins; }
	}
	check(spins == 0 && !p.worker.checkpoint_active(*id) && p.worker.base_index() == 1 && p.last(42) == "2" && p.worker.last_index() == 2,
		"held chain, capture: the checkpoint completes, then entry 2 steps and is answered 2, no turn spinning: " + std::to_string(spins) + " of " + std::to_string(turns) +
		" turns spun, base " + std::to_string(p.worker.base_index()) + ", answer " + p.last(42));
}

// Read leases during an install: the Core installs, so a frame has no lease part. A leader's append
// is held unanswered, each later frame takes its place, and the held one steps whole once the image is
// active, at turns ticking below its receipt: the vote guard runs from its receipt
// (docs/mechanisms/read-lease.md).
void lease_install() {
	const Timing lease{20, 40, 100, 200, 60000, false, 10000};
	SnapshotFixture fixture("lease-install", SnapshotLimits{7, 100000}, SnapshotFixture::quota(), true, false, lease);
	auto& worker = fixture.worker;
	auto id = worker.reserve_snapshot(fixture.context("image"));
	check(bool(id), "install: the image is reserved");
	if (!id) { return; }
	validate_incoming(fixture, *id, "image");
	check(worker.request_install(*id) == SubmitResult::Accepted, "install: the install is requested");
	std::optional<SnapshotActivation> activation;
	for (unsigned turn = 0; turn < 200 && !activation && !worker.fenced(); ++turn) { worker.run_one({0, 100}); activation = worker.snapshot_activation(); }
	check(activation && worker.busy() && worker.base_index() == 1 && worker.role() == Role::Follower && worker.leader() == 2, "install: the image is published, the Core busy until its activation");
	if (!activation) { return; }
	std::map<Token, std::vector<AppendResponse>> answered;
	std::optional<bool> granted;
	const auto drain = [&] {
		for (const auto& action : worker.take_actions()) {
			if (auto range = std::get_if<Committed>(&action)) { worker.applied({range->entries.back().index}); }
			auto send = std::get_if<Send>(&action);
			if (!send) { continue; }
			if (auto r = std::get_if<AppendResponse>(&send->message)) { answered[r->rpc].push_back(*r); }
			if (auto r = std::get_if<PreVoteResponse>(&send->message)) { granted = r->granted; }
		}
	};
	const auto submit = [&](NodeId from, Message message, std::uint64_t at) {
		Event event = Receive{from, std::move(message), {}, at};
		const auto result = worker.try_submit_retained(event); drain(); return result;
	};
	drain();
	const Entry x{2, 1, EntryKind::Command, "x"};
	check(submit(2, AppendRequest{1, 60, 1, 1, 1, 0, {x}}, 1000) == SubmitResult::Accepted && answered[60].empty(), "install: a leader's append is held unanswered");
	check(submit(2, AppendRequest{1, 61, 1, 1, 1, 0, {}}, 1010) == SubmitResult::Accepted && answered[61].empty(), "install: a later append of its term takes its place, unanswered");
	check(submit(2, TimeoutNow{1, 1, 9}, 1015) == SubmitResult::Accepted, "install: a TimeoutNow takes its place");
	check(submit(2, AppendRequest{1, 62, 1, 1, 1, 0, {x}}, 1020) == SubmitResult::Accepted && answered[62].empty(), "install: and the next append takes the TimeoutNow's");
	fixture.application_state = "image";
	check(worker.snapshot_activated(*id, activation->token) == ValidationAck::Accepted, "install: the image is activated");
	// Every turn from here ticks at 1000, below the held append's receipt (1020): a host reads its
	// clock, then admits frames stamped later.
	for (unsigned turn = 0; turn < 20 && (answered[62].empty() || !answered[62].back().success || answered[62].back().matched < 2); ++turn) { worker.run_one({1000, 100}); drain(); }
	check(!worker.busy() && worker.last_index() == 2 && !answered[62].empty() && answered[62].back().success && answered[62].back().matched == 2 && answered[60].empty() && answered[61].empty(),
		"install: once the image is active the held append steps whole, the ones it replaced never: last " + std::to_string(worker.last_index()));
	check(worker.role() == Role::Follower && worker.term() == 1, "install: the TimeoutNow it replaced never steps: no campaign, term " + std::to_string(worker.term()));
	// Its receipt (1020) is the leader's last contact: E (100) from it the guard opens.
	check(submit(3, PreVoteRequest{2, 5, 1}, 1119) == SubmitResult::Accepted, "install: a pre-vote at 1119 is stepped");
	for (unsigned turn = 0; turn < 4 && !granted; ++turn) { worker.run_one({1119, 100}); drain(); }
	check(granted && !*granted, "install: the guard runs from the held append's receipt: a pre-vote at 1119 is refused");
	granted.reset();
	check(submit(3, PreVoteRequest{2, 5, 1}, 1120) == SubmitResult::Accepted, "install: a pre-vote at 1120 is stepped");
	for (unsigned turn = 0; turn < 4 && !granted; ++turn) { worker.run_one({1120, 100}); drain(); }
	check(granted && *granted, "install: and at 1120, E after it, granted");
}

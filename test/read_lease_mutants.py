#!/usr/bin/env python3
"""Writes a read-lease mutant (docs/mechanisms/read-lease.md): a commit on top of REF whose only
change drops one rule. The plain test at it, `build/consensus_read_lease_test CASE` with the case
named below, `build/consensus_simulation_test` for "simulation", `build/consensus_driver_test CASE` for
"driver:CASE", `build/consensus_worker_test MODE` for "worker:MODE",
`build/consensus_append_overlap_test` for "append-overlap", or `build/consensus_consensus_test`
for "consensus" (`campaign job submit --fails-without --commit SHA`), proves the case catches it: a failure prints a line starting FAIL.

    test/read_lease_mutants.py REF NAME       prints the mutant commit's sha
    test/read_lease_mutants.py --list         names every mutant and its case"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "transport"))
import mutant_commit  # noqa: E402

C = "include/consensus/core.h"
D = "include/consensus/driver.h"
W = "include/consensus/worker.h"
# name: (case, (file, search, replace))
CASES = {
    # A follower anchors a grant at its arrival, not at the answer it echoes.
    "anchor-at-arrival": ("grants", ("include/consensus/core_lease.h", "answer->at + remaining - lease_rounding;", "now_ + remaining - lease_rounding;")),
    # A follower records a duplicate append's later answer, which a grant may then match.
    "duplicate-recorded": ("grants", ("include/consensus/core_lease.h", "if (seen != lease.newest.end() && request.rpc <= seen->second) { return false; }", "")),
    # A snapshot keepalive anchors with commit 0: its lease covers state below writes it acknowledged.
    "keepalive-commit-zero": ("simulation", ("include/consensus/core_replication.h", "peer.keepalive = Flight{rpc, 0, 0, probe, now_, true, recording(), 0, durable_.commit_index};", "peer.keepalive = Flight{rpc, 0, 0, probe, now_, true, recording()};")),
    # A deadline a frame's time passed waits for the next one: a transfer aborts late.
    "deadline-after-frame": ("abort", ("include/consensus/core_drive.h", "const auto driven = held_ ? driven_ : now_;", "const auto driven = now_;")),
    # A restarted voter's guard does not run from its Start.
    "start-guard-dropped": ("guards", ("include/consensus/core_lifecycle.h", "\tif (held_) { leader_contact_ = now_; }\n", "")),
    # A frame's lease step runs at the clock of the last Tick, not at its receipt.
    "frame-at-stale-tick": ("guards", ("include/consensus/core_lease.h", "\t\tnow_ = std::max(now_, receive.at);\n", "")),
    # A frame's full step runs at the clock of the last Tick, not at its receipt.
    "step-at-stale-tick": ("guards", ("include/consensus/core_receive.h", "\tif (held_) { now_ = std::max(now_, receive.at); }", "\t")),
    # A Tick earlier than a frame stepped since is dropped: the leader stops heartbeating.
    "earlier-tick-dropped": ("guards", ("include/consensus/core_drive.h", "if ((!held_ && tick.now < now_) ||", "if ((tick.now < now_) ||")),
    # A leader that leaves leadership keeps no guard.
    "leaving-unguarded": ("guards", ("include/consensus/core_election.h", "\tif (held_ && role_ == Role::Leader) { leader_contact_ = now_; }", "")),
    # A TimeoutNow leaves before the leases granted end.
    "timeout-now-unguarded": ("abort", ("include/consensus/core_election.h", "\tif (now_ < timeout_after_) { return; }\n", "")),
    # R3: a TimeoutNow waits only for the leader's own lease, not E - d past its newest grant's anchor.
    "timeout-now-at-lease-end": ("transfer-wait", ("include/consensus/core_lease.h", "timeout_after_ = std::max(timeout_after_, lease->anchor + timing_.election_min - lease_rounding);",
                                                   "timeout_after_ = std::max(timeout_after_, lease->until);")),
    # L1: appends sent before the commit index answers reads anchor the lease.
    "trailing-counted": ("trailing", ("include/consensus/core_lease.h", "\tif (!flight.recorded) { return; }\n", "")),
    # L2: the leader counts itself outside the membership in force.
    "leader-outside-counted": ("membership", ("include/consensus/core_lease.h", "\tif (is_voter(configuration_.local)) { anchors[count++] = {now_, durable_.commit_index}; }",
                                              "\tanchors[count++] = {now_, durable_.commit_index};")),
    # L3: a transfer whose TimeoutNow left aborts to leading on.
    "abort-keeps-leading": ("abort", ("include/consensus/core_drive.h", "\t\tif (held_ && left) { follower(0, output); return; }\n", "")),
    # L4: Gone and LeaderGone clear the vote guard.
    "gone-clears-guard": ("drops", ("include/consensus/core_election.h", "\tif (held_) { follower(0, output); return; }", "\tif (held_) { follower(0, output); leader_contact_ = 0; return; }")),
    # L4: answers match by token alone, across a reopen.
    "token-alone": ("identity", ("include/consensus/core_replication.h", "const bool ours = held_ && start_ && response.start == start_;", "const bool ours = held_ && start_;")),
    # L6: an entry is dropped although none dominates it.
    "undominated-dropped": ("staircase", ("include/consensus/core_lease.h", "while (last != entries.end() && last->until <= until) { ++last; }", "last = entries.end();")),
    # R1: a lone voter is leased before its commit index answers reads.
    "lone-early": ("lone", ("include/consensus/core_lease.h", "|| transfer_ || !reads_at_commit()) { return std::nullopt; }", "|| transfer_ || (!reads_at_commit() && quorum() > 1)) { return std::nullopt; }")),
    # R2: a Void leader records appends before its commit index answers reads.
    "void-records-early": ("unconfirmed", (C, "bool recording() const { return held_ && start_ && reads_at_commit(); }",
                                           "bool recording() const { return held_ && start_ && (reads_at_commit() || transfer_); }")),
    # R2: a Void leader credits appends sent before its commit index answered reads.
    "void-credits-early": ("unconfirmed", ("include/consensus/core_lease.h", "\tif (!flight.recorded) { return; }\n", "\tif (!flight.recorded && !transfer_) { return; }\n")),
    # A restarted lone voter elects itself at once (X5), inside its start guard.
    "lone-unguarded": ("lone-restart", ("include/consensus/core_drive.h", "\t\t\tif (held_ && hard_.term && heard_from_leader()) { election_deadline_ = leader_contact_ + timing_.election_min; return; }\n", "")),
    # Without leases a frame's time still moves the clock.
    "stamped-without-lease": ("at-zero", ("include/consensus/core_receive.h", "if (held_) { now_ = std::max(now_, receive.at); }", "now_ = std::max(now_, receive.at);")),
    # The lease step (A2): a follower acknowledges the appended, not the durable, log while it persists.
    "ack-stepped": ("overlap", ("include/consensus/core_lease.h", "matched = std::min(verified, durable_last());", "matched = verified;")),
    # The lease step (A2): a step's answer at once acknowledges the batch it persists.
    "ack-batch": ("overlap", ("include/consensus/core_receive.h", "const Index durable = batch.log ? batch.log->replace_from - 1 : last_index();", "const Index durable = last_index();")),
    # The lease step: a follower takes no grant while it persists.
    "grant-unstepped": ("overlap", ("include/consensus/core_lease.h", "\tfollower(source, output); leader_contact_ = now_;\n\ttake_grant(request);\n", "\tfollower(source, output); leader_contact_ = now_;\n")),
    # The lease step: a keepalive is done only if it keeps a truncation bound no non-witness reads.
    "keepalive-witness-bound": ("keepalive", ("include/consensus/core_lease.h", "(!witness_self() || std::min({request.data_matched, verified, request.commit}) == witness_bound_);", "std::min({request.data_matched, verified, request.commit}) == witness_bound_;")),
    # A persisting leader sends no keepalive.
    "busy-no-keepalive": ("overlap-leader", ("include/consensus/core_lease.h", "\tfor (auto& [id, peer] : peers_) { lease_keepalive(id, peer, output); }\n", "")),
    # A persisting leader credits no answer until its batch persists.
    "busy-no-credit": ("overlap-leader", ("include/consensus/core_lease.h", "result.done = credit_answer(receive.authenticated_peer, *response);", "result.done = busy() ? false : credit_answer(receive.authenticated_peer, *response);")),
    # The lease step (leader): the answer completing a flight is done, its acknowledgement lost.
    "completing-done": ("leader-answers", ("include/consensus/core_replication.h", "return response.read_probe != at->read_probe || (response.success && response.matched != at->through);", "return true;")),
    # The lease step (leader): a superseded success acknowledging more than the peer's matched is done.
    "superseded-progress-done": ("leader-answers", ("include/consensus/core_replication.h", "(held_ && !response.read_probe && response.matched <= peer.matched)", "held_")),
    # The lease step (follower): a frame with a commit to learn is done.
    "commit-done": ("lease-table", ("include/consensus/core_lease.h", "std::min(request.commit, verified) <= hard_.commit_index &&\n", "")),
    # The lease step (follower): an append with entries to add is done.
    "entries-done": ("lease-table", ("include/consensus/core_lease.h", "return present == request.entries.size() && matched == verified && ", "return matched == verified && ")),
    # The lease step (follower): a frame answered only for the durable part of what it verifies is done.
    "partial-done": ("lease-table", ("include/consensus/core_lease.h", "return present == request.entries.size() && matched == verified && ", "return present == request.entries.size() && ")),
    # The lease step (follower): a heartbeat below the base gets no refusal at arrival.
    "base-refusal-late": ("lease-table", ("include/consensus/core_lease.h", "if (request.entries.empty()) { answer(AppendResponse{hard_.term, request.rpc, false, 0, base_index_ + 1, request.read_probe, LogBoundary{base_index_, base_term_}}); }", "")),
    # The lease step (follower): a heartbeat past the log or of another previous term gets no refusal at arrival.
    "refusal-late": ("lease-table", ("include/consensus/core_lease.h", "if (request.entries.empty()) { answer(AppendResponse{hard_.term, request.rpc, false, 0, request.previous > last_index() ? last_index() + 1 : request.previous, request.read_probe}); }", "")),
    # The lease step (follower): a frame below the base without entries is held, not done: at a
    # compacted follower a keepalive holds its link, or displaces a held flight.
    "compacted-keepalive-held": ("lease-table", ("include/consensus/core_lease.h", "\t\treturn request.entries.empty();\n", "\t\treturn false;\n")),
    # A persisting leader asks for no Tick.
    "busy-no-deadline": ("overlap-leader", ("include/consensus/core_drive.h", "if (busy()) { return std::min(held_ && role_ == Role::Leader && !install_ && !peers_.empty() ? heartbeat_deadline_ : maximum, forwarded_deadline()); }", "if (busy()) { return forwarded_deadline(); }")),
    # A peer whose flight is out hears no keepalive.
    "flight-no-keepalive": ("append-overlap", ("include/consensus/core_drive.h", "\t\tif (heartbeat && !peer.flights.empty()) { lease_keepalive(id, peer, output); }\n", "")),
    # The Worker steps no lease part of a frame it refuses.
    "worker-no-lease-step": ("worker:--lease-slot", ("include/consensus/worker_submit.h", "if (receive && timing_.lease_drift && (waiting || holds(receive->authenticated_peer))) {", "if (receive && false) {")),
    # The Worker steps a frame's lease part only while its Core persists, not while it waits on its own storage.
    "lease-step-busy-only": ("worker:--lease-slot", ("include/consensus/worker_submit.h", "(waiting || holds(receive->authenticated_peer))", "(core_->busy() || holds(receive->authenticated_peer))")),
    # A frame passes its link's held one: the link's order breaks.
    "held-passed": ("worker:--lease-slot", ("include/consensus/worker_submit.h", "(waiting || holds(receive->authenticated_peer))", "waiting")),
    # A done frame takes its sender's slot instead of freeing its link.
    "done-held": ("worker:--lease-slot", ("include/consensus/worker_submit.h", "\t\t\tif (step.done) { return SubmitResult::Accepted; }\n", "")),
    # A leased Worker holds no frame it cannot step whole: the frame holds its link.
    "lease-hold-off": ("worker:--lease-slot", ("include/consensus/worker_submit.h", "\t\tif (!timing_.lease_drift) { return false; }\n", "\t\treturn false;\n")),
    # The slot holds only while the Core persists, not while the Worker waits on its own storage.
    "hold-busy-only": ("worker:--lease-slot", ("include/consensus/worker_submit.h", "\t\tif (!timing_.lease_drift) { return false; }\n", "\t\tif (!timing_.lease_drift || !core_->busy()) { return false; }\n")),
    # A held frame steps while the Worker waits (its output, its storage): it is held again, and the host spins.
    "held-while-waiting": ("worker:--lease-slot", (W, "return !held_.empty() && !waits(nullptr, false);", "return !held_.empty();")),
    # A D15 chain steps while the Worker waits: held again at once, each turn reports work and the loop spins (round 6's order).
    "held-chain-ungated": ("worker:--lease-held", (W, "return !held_.empty() && !waits(nullptr, false);", "return !held_.empty() && !(timing_.lease_drift && waits(nullptr, false));")),
    # An application owed while a maintenance operation is out waits for it: no Tick, no send.
    "application-waits-maintenance": ("worker:--lease-slot", (W, "bool steps_application() const noexcept { return application_ && timing_.lease_drift && maintenance_io_ && !maintenance_io_->done() && output_.empty(); }",
                                                              "bool steps_application() const noexcept { return false; }")),
    # The slot holds a frame of one kind only: a failure behind a held success waits with the host.
    "held-same-kind": ("worker:--lease-slot", ("include/consensus/worker_submit.h", "if (slot == held_.end()) { held_.push_back(std::move(receive)); } else { *slot = std::move(receive); }",
        "if (slot == held_.end()) { held_.push_back(std::move(receive)); } else if (slot->message.index() == receive.message.index()) { *slot = std::move(receive); } else { return false; }")),
    # A held frame steps whole with no receipt: the vote guard runs from the turn's Tick (B3).
    "held-unstamped": ("worker:--lease-install", ("include/consensus/worker_submit.h", "\tEvent event = std::move(held_.front()); held_.erase(held_.begin());", "\theld_.front().at = 0; Event event = std::move(held_.front()); held_.erase(held_.begin());")),
    # A leader owing its checkpoint's cutover sends nothing while a maintenance operation is out.
    "cutover-no-heartbeat": ("worker:--lease-slot", ("include/consensus/worker_turn.h", "if (cutover_debt_) { ingest(core_->lease_tick(current_time)); } else { submit(current_time, true); }", "if (!cutover_debt_) { submit(current_time, true); }")),
    # B6: a held frame steps after the next checkpoint or source operation: it waits out a whole checkpoint preparation.
    "held-after-preparation": ("worker:--lease-slot", [
        ("include/consensus/worker_turn.h", "\t\t// A held frame steps before the next checkpoint or source operation, which it would wait out.\n\t\tif (steps_held()) { return submit_held(); }\n", ""),
        ("include/consensus/worker_turn.h", "\t\tauto result = try_submit(current_time);\n\t\treturn result == SubmitResult::Accepted ? TurnResult::Idle",
            "\t\tif (steps_held()) { return submit_held(); }\n\t\tauto result = try_submit(current_time);\n\t\treturn result == SubmitResult::Accepted ? TurnResult::Idle"),
    ]),
    # Read frames take the slot: a follower's read answer waits, and a leader's read request displaces a held answer.
    "reads-held": ("worker:--lease-slot", ("include/consensus/core_lease.h", "\tif (auto request = std::get_if<ReadIndexRequest>(&message)) { return request->term <= hard_.term; }\n\tif (auto response = std::get_if<ReadIndexResponse>(&message)) { return response->term <= hard_.term; }\n", "")),
    # A read frame of a later term is stepped whole at its lease step, its term never persisted.
    "reads-any-term": ("lease-table", ("include/consensus/core_lease.h", "\tif (auto request = std::get_if<ReadIndexRequest>(&message)) { return request->term <= hard_.term; }\n\tif (auto response = std::get_if<ReadIndexResponse>(&message)) { return response->term <= hard_.term; }\n",
        "\tif (std::holds_alternative<ReadIndexRequest>(message) || std::holds_alternative<ReadIndexResponse>(message)) { return true; }\n")),
    # A pre-vote takes the slot instead of its answer at once.
    "prevote-held": ("worker:--lease-slot", ("include/consensus/core_lease.h", "\tif (std::holds_alternative<PreVoteRequest>(message)) { return true; }\n", "")),
    # A read admitted while the leader persists sends its probe at once: the drive runs while busy.
    "admit-probes-busy": ("leader-answers", ("include/consensus/core_reads.h", "if (!busy() && peer.flights.empty() && needed) { replicate(id, peer, output, needed); }", "if (peer.flights.empty() && needed) { replicate(id, peer, output, needed); }")),
    # Reads while persisting (read-lease.md): a keepalive carries no probe, so a persisting leader
    # confirms no read.
    "keepalive-no-probe": ("read-answers", ("include/consensus/core_replication.h", "\tconst auto probe = needed_probe(id);\n\tauto rpc = token(); peer.keepalive", "\tconst Token probe = 0;\n\tauto rpc = token(); peer.keepalive")),
    # A probe is acknowledged only at the answer's full step, which a persist holds.
    "ack-at-full-step": ("read-answers", [
        ("include/consensus/core_replication.h", "\tif (response.start == start_) { acknowledge_read(source, response.read_probe); }\n", ""),
        ("include/consensus/core_replication.h", "\tauto& peer = peers_.find(source)->second;\n\tauto at = std::find_if(peer.flights.begin(), peer.flights.end(), [&](const Flight& f) { return f.rpc == response.rpc; });\n\tif (at == peer.flights.end()) {",
         "\tauto& peer = peers_.find(source)->second;\n\tif (response.start == start_) { acknowledge_read(source, response.read_probe); }\n\tauto at = std::find_if(peer.flights.begin(), peer.flights.end(), [&](const Flight& f) { return f.rpc == response.rpc; });\n\tif (at == peer.flights.end()) {")]),
    # A refusal of the leader's own start (a compacted follower's keepalive answer) confirms nothing.
    "refusal-unacked": ("read-answers", ("include/consensus/core_replication.h", "if (response.start == start_) { acknowledge_read", "if (response.success && response.start == start_) { acknowledge_read")),
    # Any answer of the term confirms, one answering another start's frame too.
    "refusal-any-start": ("read-answers", ("include/consensus/core_replication.h", "if (response.start == start_) { acknowledge_read", "if (true) { acknowledge_read")),
    # F1: a success of another start confirms: after a same-term reopen, the previous start's probe.
    "success-any-start": ("read-answers", ("include/consensus/core_replication.h", "if (response.start == start_) { acknowledge_read", "if (response.success || response.start == start_) { acknowledge_read")),
    # A persisting leader's lease step confirms a read but answers it only at the next full step.
    "lease-step-unready": ("read-answers", ("include/consensus/core_lease.h", "\t\t\tresult.done = credit_answer(receive.authenticated_peer, *response);\n\t\t\tready_reads(result.actions);\n",
                                            "\t\t\tresult.done = credit_answer(receive.authenticated_peer, *response);\n")),
    # A persisting follower's next_deadline() omits its forwarded reads' deadline.
    "busy-deadline-unarmed": ("read-follower", ("include/consensus/core_drive.h", "heartbeat_deadline_ : maximum, forwarded_deadline()); }", "heartbeat_deadline_ : maximum, maximum); }")),
    # Reads complete only while nothing persists.
    "reads-wait-persist": ("read-follower", ("include/consensus/core_reads.h", "\tif (install_) { return; }\n\tif (role_ != Role::Leader) {", "\tif (busy()) { return; }\n\tif (role_ != Role::Leader) {")),
    # An Applied while a persist is outstanding completes no read.
    "applied-waits-persist": ("read-follower", ("include/consensus/core_log.h", "\tif (!busy()) { deliver(output); }\n\tready_reads(output);", "\tif (!busy()) { deliver(output); ready_reads(output); }")),
    # A persisting follower refuses no read at its deadline.
    "deadline-waits-persist": ("read-follower", (C, "lease_heartbeat(output); expire_reads(output); }", "lease_heartbeat(output); }")),
    # One answer confirms only the read whose probe it echoes, oldest first.
    "probe-exact": ("read-overlap", [
        ("include/consensus/core_reads.h", "read.probe <= probe && read.term", "read.probe == probe && read.term"),
        ("include/consensus/core_reads.h", "is_voter(peer)) { newest = read.probe; }", "is_voter(peer)) { return read.probe; }")]),
    # A read counts a learner's acknowledgement toward its quorum (D4).
    "read-counts-non-voters": ("consensus", ("include/consensus/core_reads.h", "return std::size_t(std::count_if(read.acknowledgements.begin(), read.acknowledgements.end(), [&](NodeId id) { return is_voter(id); }));", "return read.acknowledgements.size();")),
    # The Driver opens a leased group on its Scheduler's clock, which stops in suspend.
    "driver-serves-leases": ("driver:lease_refused", ("include/consensus/driver_calls.h", "\tif (options.timing.lease_drift) { throw", "\tif (false) { throw")),
}
mutant_commit.MUTANTS = {name: edit for name, (case, edit) in CASES.items()}

if __name__ == "__main__":
    if sys.argv[1:] == ["--list"]:
        print("\n".join(f"{name} {case}" for name, (case, edit) in CASES.items()))
        sys.exit(0)
    sys.exit(mutant_commit.main())

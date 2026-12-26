#!/usr/bin/env python3
# Copies include/ to OUT/include with one seeded fault, which waiter_test, driver_test,
# driver_close_test, membership_test, lazy_noop_test or the Driver simulation must catch (under ASan for the resume-before-unlink
# pair). Each names its header, the text it replaces and the replacement, or a list of those:
#   driver_mutants.py NAME OUT      (NAME "list" prints the names; "check" applies every mutant
#                                    into OUT and fails if any pattern does not match exactly once)
import pathlib, shutil, sys

MUTANTS = {
    # The Worker answers the latest membership as the committed one: GroupState's
    # committed_membership runs ahead of the commit index (driver_test committed_membership,
    # committed_membership_lone; worker_test --committed-membership).
    "committed-membership-latest": ("worker.h",
        "std::optional<Membership>(core_->committed_membership())",
        "std::optional<Membership>(core_->membership())",
    ),
    # The Core's committed membership is the latest: the simulation's committed-membership
    # invariant (simulation_test, built with this include copy) catches it.
    "core-committed-membership-latest": ("core.h",
        "const Membership& committed_membership() const noexcept { return membership_at(durable_.commit_index); }",
        "const Membership& committed_membership() const noexcept { return membership(); }",
    ),
    # A snapshot install that retains no suffix and names no membership (the fixed voters) keeps
    # the node's old base membership (membership_test install_back_to_founding).
    "install-keeps-base": ("core_log.h",
        "base_membership_ = operation.membership ? *operation.membership : fixed_membership(configuration_);",
        "if (operation.membership) { base_membership_ = *operation.membership; }",
    ),
    # The lazy NoOp (docs/mechanisms/lazy-noop.md) without condition (1)'s commit == last: the D4
    # handoff's target defers its NoOp (membership_test).
    "lazy-any-commit": ("core.h",
        "return lone_voter() && commit == last && retained_.batch_entries >= 2; }",
        "return lone_voter() && retained_.batch_entries >= 2; }",
    ),
    # The lazy NoOp where it cannot share a write's batch (retained.batch_entries 1): the first
    # proposal never places (lazy_noop_test batch_one; driver_close_test lazy_batch_one).
    "lazy-ignores-batch": ("core.h",
        "return lone_voter() && commit == last && retained_.batch_entries >= 2; }",
        "return lone_voter() && commit == last; }",
    ),
    # Recovery keeps the bundle's hard state over a closed record's: a new process re-elects the
    # ballot's term (driver_close_test lazy_close; lazy_noop_test supersede).
    "closed-bundle-only": ("storage.h",
        "\t\t\thard = merged; sequence_ = sequence;\n",
        "\t\t\tsequence_ = sequence;\n",
    ),
    # Recovery drops an equal-term record's vote where the bundle has none: the node can vote
    # twice in the term (lazy_noop_test supersede).
    "supersede-drops-vote": ("storage.h",
        "\t\t\t\tmerged.voted_for = closed.voted_for;\n",
        "",
    ),
    # The closed record's hard state is merged only when the table holds the group closed, not
    # from the log's restaged record after a reopen (driver_close_test lazy_kill_after_reopen).
    "closed-table-only": [
        ("worker_open.h",
         "\tscheduling_.async_appends = scheduling_.async_storage = true;\n\tvalidate_configuration(admission);\n",
         "\tscheduling_.async_appends = scheduling_.async_storage = true;\n\tvalidate_configuration(admission);\n\tmutant_host_ = &host; mutant_group_ = group;\n"),
        ("worker_open.h",
         "inline void Worker::recover(Restore restore_application) {\n\tunopened();\n",
         "inline void Worker::recover(Restore restore_application) {\n\tunopened();\n\tconst bool tabled = mutant_host_ && mutant_host_->status(mutant_group_) == kronuz::journal::GroupStatus::closed;\n"),
        ("worker_open.h",
         "recovery.supersede(selected.sequence, decode_closed_hard(selected.closed, configuration_));",
         "recovery.supersede(selected.sequence, tabled ? decode_closed_hard(selected.closed, configuration_) : HardState{});"),
        ("worker.h",
         "\tstd::string initialization_;\n",
         "\tstd::string initialization_;\n\tkronuz::journal::Host* mutant_host_ = nullptr; std::uint64_t mutant_group_ = 0;\n"),
    ],
    # A close supersedes batches after a log change: a created group with founding limits forgets
    # its founding record (driver_close_test lazy_created_founding).
    "ballot-close-ignores-log": ("worker_close.h",
        "\treturn log_sequence_ <= frontier.base_sequence || (log_sequence_ == 1 && bare(frontier) && options_founded_);\n",
        "\treturn true;\n",
    ),
    # A created group closes over a founding record the options do not give: a new process
    # recovers the options' membership, not its founding limits (driver_close_test
    # lazy_created_founding).
    "ballot-close-ignores-founding": ("worker_close.h",
        "(log_sequence_ == 1 && bare(frontier) && options_founded_)",
        "(log_sequence_ == 1 && bare(frontier))",
    ),
    # Recovery from a closed record over the founding record keeps the options' hard state, not
    # the record's: a new process re-elects the ballot's term (driver_close_test lazy_created_close).
    "closed-founding-ignored": ("worker_open.h",
        "recovery.supersede(at, hard);",
        "recovery.supersede(at, HardState{});",
    ),
    # A recovered group's founding record is judged by the options, not by the record the log
    # holds: one founded with limits, recovered (no founding handed to the Worker), closes over its
    # founding record and a new process loses its limits (driver_close_test
    # lazy_created_founding_recovered).
    "founding-from-options": ("worker_open.h",
        "if (sequence == 1) { options_founded_ = options_record(bytes); }",
        "if (sequence == 1) { options_founded_ = options_record(initial_record()); }",
    ),
    # Recovery does not read whether the replayed founding record is the options' own: a created
    # group killed before its close is released by the next process's close (driver_close_test
    # lazy_created_killed).
    "founding-ignores-log": ("worker_open.h",
        "if (sequence == 1) { options_founded_ = options_record(bytes); }",
        "",
    ),
    # The closed record's configuration digest is not compared: a closed created group recovers
    # under another fixed configuration (driver_close_test lazy_created_configuration;
    # lazy_noop_test closed_hard).
    "closed-configuration-unchecked": ("storage.h",
        "\tif (get32(bytes) != configuration_digest(expected)) { throw Corruption(\"stored fixed configuration does not match\"); }\n",
        "\tget32(bytes);\n",
    ),
    # Driver::close drops its mode: a deferred close commits its table record at once
    # (driver_close_test close_modes).
    "close-drops-mode": ("driver.h",
        "\t\t\tg.worker->close_mode(now ? Close::now : Close::deferred);\n",
        "",
    ),
    # Joined closes take the last one's mode: a deferred close joined by one made now stages
    # (driver_close_test close_modes).
    "close-last-mode": ("driver.h",
        "now |= x->kind == Kind::close && !x->deferred;",
        "now = x->kind == Kind::close ? !x->deferred : now;",
    ),
    # ChangeMembership on a lazy leader answers NotReady without appending the NoOp: it never
    # passes (lazy_noop_test change_membership).
    # The Driver submits a lazy leader's change without its NoOp: the Core rejects it NotReady
    # (driver_test rows, lazy_change_lost).
    "change-skips-lazy-noop": ("driver.h",
        "if (std::holds_alternative<ChangeMembership>(*x->event) && w.noop_deferred() && x->noop != w.term()) {",
        "if (false) {",
    ),
    "change-skips-noop": ("core_membership.h",
        "\t\tif (noop_deferred_ && !append_noop({}, output)) { reject(RejectReason::LogFull); return; }\n",
        "",
    ),
    # The continuation pack at the manifest bound before journal-clean-close (332, not 336):
    # worker_test --continuation-pack pins 1191 bytes and finds 1179.
    "pack-pre-clean-close-bound": ("worker_submit.h",
        "pack = kronuz::journal::detail::resources_add(pack, kronuz::journal::Journal::append_footprint(tick.appends[i].encoded_bytes).peak);",
        "pack = kronuz::journal::detail::resources_add(pack, kronuz::journal::StorageResources{24 + tick.appends[i].encoded_bytes + 332, 1});",
    ),
    # A lazy leader's index bound forgets the deferred NoOp: a proposal near exhaustion lands at
    # maximum - 1 behind it (consensus_test compacted_index_exhaustion).
    "lazy-index-ignores-noop": ("core_log.h",
        "if (last_index() + entries + noop_deferred_ >= maximum - 1 ||",
        "if (last_index() + entries >= maximum - 1 ||",
    ),
    # The staged flush counts the lazy NoOp as a proposal: a depth-1 pipeline holds two
    # (driver_pipeline_test lone).
    "staged-counts-noop": ("core_log.h",
        "\treturn count - noops;\n",
        "\treturn count;\n",
    ),
    # A lazy leader refuses reads until its first write (lazy_noop_test election).
    "lazy-refuses-reads": ("core_reads.h",
        "\treturn noop_deferred_ && commit == last_index();\n",
        "\treturn false;\n",
    ),
    # GroupState::last reports the commit index instead of the log end.
    "group-last-committed": ("driver.h",
        "w.committed(), w.applied_index(), w.last_index(), w.membership()",
        "w.committed(), w.applied_index(), w.committed(), w.membership()",
    ),
    # Completion resumes the caller before it unlinks the waiter from the group.
    "complete-resumes-before-unlink": ("driver.h",
        "\t\tunlink(g, w);\n\t\tif (!w.claim(Waiter::completed)) { return; }\n\t\tw.error = std::move(error);\n\t\tw.home.post(w.handle);\n",
        "\t\tif (!w.claim(Waiter::completed)) { unlink(g, w); return; }\n\t\tw.error = std::move(error);\n\t\tw.home.post(w.handle);\n\t\tunlink(g, w);\n",
    ),
    # A cancel's hop resumes the caller before it unlinks the waiter.
    "hop-resumes-before-unlink": ("driver.h",
        "\t\t\t\tif (w->owner) { w->hop_to(w->owner, *w); }\n\t\t\t\tw->home.post(w->handle);\n",
        "\t\t\t\tauto* owner = w->owner;\n\t\t\t\tw->home.post(w->handle);\n\t\t\t\tif (owner) { w->hop_to(owner, *w); }\n",
    ),
    # A waiter destroyed unresumed (teardown) stays linked.
    "destructor-leaves-linked": ("driver.h",
        "\t\t\tcallback.reset();  // waits for a callback running on another thread\n\t\t\tif (waiter.owner) { driver.unlink(*static_cast<Group*>(waiter.owner), waiter); }\n",
        "\t\t\tcallback.reset();  // waits for a callback running on another thread\n",
    ),
    # Close frees the group's state while waiters are still linked.
    "close-frees-with-waiters": ("driver.h",
        "\t\tif (others) { return; }\n",
        "",
    ),
    # Close after shutdown links its waiter on a loop nothing steps (ff0cdbc's close).
    "close-after-stop-links": ("driver.h",
        "\t\tif (stopping_) { call.fail(std::make_exception_ptr(task::cancelled{})); co_await call; co_return; }\n",
        "",
    ),
    # A Sink's throw mid-batch leaves the Worker unfenced (the rest of the batch lost).
    "sink-throw-unfenced": ("driver.h",
        "\t\t\tw.fence(g.fence_reason);\n",
        "",
    ),
    # leave() closes its group and deletes nothing (docs/DRIVER.md, Leave and rejoin): the host
    # keeps the closed group, so node 3's fresh create fails in driver_leave_test.
    "leave-skips-delete": ("driver.h",
        "\t\t\thost_.delete_group(id);\n",
        "",
    ),
    # leave() fails with delete_group's EWOULDBLOCK instead of waiting for the staged records'
    # turn: driver_leave_test busy fails.
    "leave-no-retry": ("driver.h",
        "\t\tif (left && !stopping_ && settling(g.id, left)) { watch(g); return; }\n",
        "",
    ),
    # A local checkpoint captures none of the retained log above its boundary (msg-1).
    "checkpoint-drops-suffix": ("core_snapshot.h",
        "\tif (capture_mode_) { captured_ = std::make_unique<FrozenCheckpoint>(FrozenCheckpoint(*this, id, state, entries_.size() - first)); }\n",
        "\tif (capture_mode_) { captured_ = std::make_unique<FrozenCheckpoint>(FrozenCheckpoint(*this, id, state, 0)); }\n",
    ),
    # A shared append acknowledges its record (Persisted) once staged, before its loop's turn
    # barrier makes it durable; the Driver simulation's power cuts catch it.
    "ack-before-turn-barrier": ("worker_turn.h",
        "\t\t\tif (!io_job_->done()) {\n\t\t\t\tif (io_persist_token_ && core_->busy()) { ingest(core_->step(current_time)); }\n",
        "\t\t\tif (!io_job_->done() && io_persist_token_ && store_.shared()) {\n\t\t\t\tauto token = *io_persist_token_; io_persist_token_.reset();\n\t\t\t\tingest(core_->step(current_time)); ingest(core_->step(Persisted{token})); ++foreground_; return TurnResult::Completed;\n\t\t\t}\n\t\t\tif (!io_job_->done()) {\n\t\t\t\tif (io_persist_token_ && core_->busy()) { ingest(core_->step(current_time)); }\n",
    ),
    # A repair below base_index passes the Core's check (tools/mutants.sh's), which the Driver
    # simulation's repairs below a checkpoint reach.
    "repair-below-base": ("core_snapshot.h",
        "if (b.index < base_index_ || b.index > durable_.commit_index ||",
        "if (b.index > durable_.commit_index ||",
    ),
    # D3's removal is proposed from any drive, not only an admitted Tick: the Persisted after
    # the promotion's commit then persists with no reservation (driver_replace_test).
    "removal-from-any-drive": ("core_drive.h",
        "\tif (tick) {\n\t\tif (auto next = removal())",
        "\tif (true) {\n\t\tif (auto next = removal())",
    ),
    # A leader's Tick is admitted with no reservation though its removal is due (driver_replace_test).
    "removal-tick-unplanned": ("worker_submit.h",
        "plan = removal ? plan_event(ChangeMembership{0, std::move(*removal)}, false, limits_, scheduling_.retained) : EventAdmissionPlan{};",
        "plan = EventAdmissionPlan{}; (void)removal;",
    ),
    # Both: the code before D3's funded removal, where Xapiand's placement repair fenced
    # (driver_replace_test's seed 26 has its shape).
    "removal-unreserved": [
        ("core_drive.h", "\tif (tick) {\n\t\tif (auto next = removal())", "\tif (true) {\n\t\tif (auto next = removal())"),
        ("worker_submit.h", "plan = removal ? plan_event(ChangeMembership{0, std::move(*removal)}, false, limits_, scheduling_.retained) : EventAdmissionPlan{};",
            "plan = EventAdmissionPlan{}; (void)removal;"),
    ],
    # Quiescence (quiescence_test): a leader takes a woken follower's unprompted acknowledgement
    # as nothing new and rests with that follower's timer running (s1, s6; driver_replace_test 1 1080 quiesce).
    "wake-ack-unanswered": ("core_replication.h",
        "\t\tpeer.told = 0; peer.woke = next_token_;\n",
        "",
    ),
    # ... or counts an answer the acknowledgement overtook (s4).
    "wake-ack-overtaken": ("core_replication.h",
        "\t\tif (at->rpc > peer.woke) { peer.told = std::max(peer.told, at->commit); }\n",
        "\t\tpeer.told = std::max(peer.told, at->commit);\n",
    ),
    # A woken follower acknowledges once, not every heartbeat until it rests (s5).
    "wake-ack-once": ("core_drive.h",
        "\tacknowledge_at_ = deadline(timing_.heartbeat);\n\toutput.emplace_back(Send{leader_, AppendResponse{",
        "\tacknowledge_at_ = maximum - 1;\n\toutput.emplace_back(Send{leader_, AppendResponse{",
    ),
    # A stale frame that ends a follower's rest leaves it owing nothing (s7).
    "stale-frame-silent": ("core_drive.h",
        "\tif (stale && acknowledge_at_ == maximum) { acknowledge_at_ = deadline(timing_.heartbeat); }  // its answer went with it\n",
        "",
    ),
    # A follower woken while it persists drops its acknowledgement (s2).
    "wake-ack-dropped-busy": ("core_drive.h",
        "\tif (now_ < acknowledge_at_ || busy()) { return; }\n",
        "\tif (busy() && now_ >= acknowledge_at_) { acknowledge_at_ = deadline(timing_.heartbeat); }\n\tif (now_ < acknowledge_at_ || busy()) { return; }\n",
    ),
    # recover's gate runs after Start, once the open completes (consensus:recover-gate): a refused
    # lone voter has already campaigned and a refused follower voted (driver_test recover_gate_*).
    "gate-after-start": ("driver.h",
        "\t\t\t\tif (auto refused = refuse(*call.group, accept)) { call.fail(std::move(refused)); }\n\t\t\t\tcall.group->opened = true;\n\t\t\t}\n\t\t\tcatch (...) { call.fail(opening_error(id)); }\n\t\t}\n\t\tco_await call;\n",
        "\t\t\t\tcall.group->opened = true;\n\t\t\t}\n\t\t\tcatch (...) { call.fail(opening_error(id)); }\n\t\t}\n\t\tco_await call;\n\t\tif (auto* g = live(id)) { if (auto refused = refuse(*g, accept)) { std::rethrow_exception(refused); } }\n",
    ),
    # create_from_capture takes its group with create, whose first records (an empty checkpoint,
    # then the founding batch) are durable before the capture's artifacts: a cut between them
    # reopens a fresh group at base 0, term 0 (driver_found_test cut).
    "found-by-create": ("worker_open.h",
        "\t\tstore_.found(identity, capture_sequence); store_.inventory_step(scheduling_.scan_entries);\n",
        "\t\tstore_.create(identity); initialization_ = initial_record(); store_.inventory_step(scheduling_.scan_entries);\n",
    ),
    # A witness incarnation may become a learner or voter (R16).
    "witness-becomes-data": ("core_membership.h",
        "\t\tif (old && old->role == MemberRole::Witness && x.role != MemberRole::Witness) { reject(RejectReason::InvalidMembership); return; }\n",
        "",
    ),
}

ROOT = pathlib.Path(__file__).resolve().parent.parent

def apply(name, out):
    """Copies include/ to out/include with the mutant applied; returns an error text or None.
    A pattern that does not match exactly once is an error: the mutant would prove nothing."""
    shutil.rmtree(out / "include", ignore_errors=True)
    shutil.copytree(ROOT / "include", out / "include")
    edits = MUTANTS[name]
    for header, search, replace in edits if isinstance(edits, list) else [edits]:
        path = out / "include" / "consensus" / header
        text = path.read_text()
        if text.count(search) != 1:
            return "mutation point not found once: " + name
        path.write_text(text.replace(search, replace, 1))
    return None

def main():
    name = sys.argv[1]
    if name == "list":
        print("\n".join(MUTANTS))
        return
    if name == "check":  # applies every mutant into scratch directory OUT; fails if any does not apply
        out = pathlib.Path(sys.argv[2])
        errors = [e for n in MUTANTS if (e := apply(n, out))]
        shutil.rmtree(out / "include", ignore_errors=True)
        if errors:
            sys.exit("\n".join(errors))
        print("all %d mutants apply" % len(MUTANTS))
        return
    error = apply(name, pathlib.Path(sys.argv[2]))
    if error:
        sys.exit(error)

main()

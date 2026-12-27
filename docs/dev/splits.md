# Large files and class bodies: verdicts and layout

consensus follows cpp-libraries' [docs/SPLITTING.md](https://github.com/Kronuz/cpp-libraries/blob/main/docs/SPLITTING.md):
a hand-written file over 1,000 lines gets a look, and is split only where its pieces are each
easier to work on than the whole; no class body runs over 1,000 lines. This page gives each
flagged file its verdict and lists the pieces.

## The restructured classes

Five class bodies held every definition of several mechanisms. Each now holds what a reader needs
to see the whole: the data members, the nested types, and every member's declaration with its
comment, in the order the class always had. A definition that fits on one line stays beside its
declaration (accessors, forwarding calls). Every other definition sits, unchanged but for its
indentation, in the header of its mechanism, as an out-of-class `inline` definition (a template
definition for Driver). The class's header keeps its path, includes the pieces after the class,
and is what callers include; each piece includes the class's header, so it compiles alone
(`#pragma once` breaks the cycle).

cpp-libraries' `tools/outline.py` made each move from a map, quoted in its commit's message;
`tools/split_check.py --members` proves the bodies unchanged, and `docs/dev/fnsizes_diff.sh`
compares every function's size in Release builds before and after.

| Class | Body before | Body after | Header after |
|---|---|---|---|
| `Core` (`core.h`) | 2,040 | 576 | 713 |
| `Worker` (`worker.h`) | 1,432 | 367 | 482 |
| `Driver` (`driver.h`) | 1,259 | 389 | 629 |
| `HostTransport` (`transport/host_transport.h`) | 1,794 | 501 | 945 |
| `Simulation` (`test/simulation_test.cc`) | 1,012 | 167 | 1,748 |

### What a Release build changes

A moved definition says `inline`: in a header, an out-of-class definition must, or every translation
unit that includes it defines the function again (one definition rule). Clang adds its `inlinehint`
attribute to a function whose declaration says `inline` and to nothing defined inside the class, so
its inliner raises the threshold for each moved definition and inlines more of them. The source has
no other difference: `split_check --members` proves the bodies unchanged. The probe (job
261226-180155-6aec7b) compiled `Core` at the base and at the head and read the emitted IR: five
members (`lone_voter`, `reads_at_commit`, `begin_retirement`, `leader_node`, `token`) carry no
`inlinehint` at the base and carry it at the head. GCC treats an in-class definition as declared
inline, so it should see no difference (not built with GCC here).

The `fnsizes_diff.sh` run (job 261226-174830-d76b0f, Release with LTO, base against head) shows it
as size changes in `__text`:

| Binary | `__text` base | `__text` head | Change |
|---|---|---|---|
| `consensus_test` | 921,344 | 923,648 | +0.25% |
| `rpc_host_test` | 779,157 | 780,901 | +0.22% |
| `groups_test` | 1,821,456 | 1,830,720 | +0.51% |
| `driver_test` | 1,319,632 | 1,329,232 | +0.73% |
| `simulation_test` | 1,203,168 | 1,212,048 | +0.74% |
| `driver_close_test` | 1,412,800 | 1,426,512 | +0.97% |
| `worker_test` | 1,869,568 | 1,896,064 | +1.42% |

`Driver` is a template and gains no `inline`; its functions change only where they inline a `Core`
or `Worker` callee. The `__gcc_except_tab` rows listed in the diff differ by label number only. No portable
spelling keeps the class's shape and drops the hint (`constexpr` instead of `inline` changes the
code), so it stays.

### Timing at both commits

Three strict jobs, each building Release in its own checkout and running five rounds of
`flow_bench` (`one` with pipeline 4 and 256 KiB commands, `one` with pipeline 8 and 1 KiB commands,
`many`, `gap`; 5 s each, modeled barrier 1000 us) and `transport_idle hop 4`, on one macOS x86_64
host (16 CPUs; both binaries Mach-O x86_64, Release, no LTO): base `dde8c7e` twice (A1 job
261226-184904-043ce4, A2 job 261226-184909-adace3) and the head `a7e00ca` once (job
261226-184907-825b00), in that order A1, head, A2. Median of the five rounds, with the range:

| Row | A1 base | A2 base | Head |
|---|---|---|---|
| `one` 256 KiB commands, committed MB/s | 86.5 [82.7, 87.6] | 83.8 [82.1, 85.0] | 84.6 [82.3, 85.3] |
| same, commit p50 / p99 (us) | 6,552 / 8,358 | 6,983 / 8,976 | 6,685 / 8,829 |
| `one` 1 KiB commands, commands in 5 s | 1,663 [1,513, 1,699] | 1,555 [1,525, 1,621] | 1,532 [1,506, 1,636] |
| same, commit p50 / p99 (us) | 6,075 / 6,627 | 6,428 / 7,388 | 6,480 / 7,366 |
| `many`, leader MB/s | 40.6 [40.5, 40.6] | 40.6 [40.5, 40.6] | 40.5 [40.5, 40.6] |
| same, node 2 apply p99 (us) | 22,281 | 22,647 | 23,018 |
| `gap`, data MB/s | 434.6 [375.7, 455.3] | 424.5 [397.5, 445.3] | 431.9 [402.6, 445.6] |
| same, control delay p50 / p99 (us) | 4,140 / 6,463 | 4,587 / 6,991 | 4,456 / 6,936 |
| `hop`, streamed control frame, receiver ns per frame (same loop / other loop) | 742 / 667 | 758 / 674 | 777 / 698 |
| `hop`, streamed data frame (same / other) | 877 / 791 | 900 / 808 | 893 / 792 |
| `hop`, frame sent alone (same / other) | 43,422 / 64,605 | 48,510 / 71,621 | 49,059 / 66,932 |

The two base runs differ from each other by up to 6.5% (the 1 KiB commands, 1,663 against 1,555),
so the A/A band is that wide. The head is inside the band on every row except two by margins
smaller than the band: the 1 KiB commands (1,532, 1.5% under A2's 1,555) and its commit p50
(6,480 us, 0.8% over A2's 6,428 us); both sit inside the base rounds' own ranges. The head is no
slower than the base beyond the run-to-run difference of the base itself.

### Core

| Header | Lines | Mechanism |
|---|---|---|
| `core_lifecycle.h` | 164 | construction, the step, Start, reopen and close, fencing and retirement |
| `core_drive.h` | 174 | the clock: Tick, its deadlines, the drive, and quiescence's rest and wake |
| `core_election.h` | 183 | pre-votes and votes, following and leading, the lazy NoOp and leadership transfer |
| `core_receive.h` | 196 | a frame's receipt: validation, the term rule, and a follower's appends |
| `core_replication.h` | 165 | replication as leader: appends to each peer, pacing, answers, the commit index |
| `core_log.h` | 151 | proposals and the staged batch, persistence and Persisted, delivery |
| `core_membership.h` | 199 | the configurations in force, D3 changes and removals, the limits each applies |
| `core_snapshot.h` | 313 | image flights, local checkpoints and their capture, installs, repair, install requests |
| `core_reads.h` | 124 | ReadIndex confirmed by probes, and a follower's reads at its leader |
| `core_lease.h` | 171 | read leases: the leader's lease and grants, the follower's ring, the lease step |

### Worker

| Header | Lines | Mechanism |
|---|---|---|
| `worker_open.h` | 244 | construction, founding, creation from a capture, recovery, the configuration's checks |
| `worker_turn.h` | 273 | run_one and turn, the Core's deadlines, IO hand-off, ingestion of the Core's actions |
| `worker_submit.h` | 119 | an event's submission and continuation pack, and the frames held until they step |
| `worker_checkpoint.h` | 282 | local checkpoints, and the maintenance that stores a checkpoint or install and reclaims |
| `worker_snapshot.h` | 193 | incoming snapshots: chunks, validation, the install request and activation |
| `worker_source.h` | 114 | the snapshot source: an image read and sent to a peer, credited chunk by chunk |
| `worker_close.h` | 92 | draining, retirement's turns, the Store's close into the host, fencing |

### Driver

| Header | Lines | Mechanism |
|---|---|---|
| `driver_calls.h` | 382 | the plain calls on the loop and the task calls, with create's and recover's refusals |
| `driver_waiters.h` | 201 | a call's frame and the run frame's wait, their hops, and their resolution |
| `driver_loop.h` | 362 | the run frame, each group's step, admission, the Worker's actions and IO, the wheel |
| `driver_install.h` | 154 | a checkpoint's capture read into the Worker, and transfers through the snapshot channel |
| `driver_close.h` | 110 | close (D8): refusing new calls, draining, the close's end, leave's delete |

### HostTransport

| Header | Lines | Mechanism |
|---|---|---|
| `transport/host_transport_hosting.h` | 138 | construction, the loops, stored groups, admitted and removed nodes, reload and boot |
| `transport/host_transport_send.h` | 388 | frames posted to their connection, the send bound, the rings, credit, the feed |
| `transport/host_transport_links.h` | 187 | a connection up, rotated, ended or promoted; a node gone; drain and stop |
| `transport/host_transport_receive.h` | 241 | each frame read, a later link's frames held, the batches and their delivery |
| `transport/host_transport_rpc.h` | 431 | the RPC lane on Bulk: calls, tables, placement, drains and hand-backs, deadlines |
| `transport/host_transport_fetch.h` | 151 | the fetch (method 1, D8) across its calls, and the server's reply |

### The simulation harness

`test/simulation_test.cc` is one translation unit whose harness lives in an anonymous namespace, so
its definitions stay in the file: right after the class, grouped under a comment line each (the
run, faults, storage and application, operations, T2's forced schedules, delivery, the oracles).

## Verdicts for the other files over 1,000 lines

| File | Lines | Verdict |
|---|---|---|
| `include/consensus/transport/rpc.h` | 1,007 | Kept whole: one protocol, the lane's codec, call table and `Lane` (640-line body) |
| `test/simulation_test.cc` | 1,748 | Kept whole: Core's randomized simulation, its harness and the scenarios it drives |
| `test/driver_simulation.cc` | 1,017 | Kept whole: the Driver's simulation harness, one unit |
| `test/transport/groups_test.cc` | 3,874 | Split into six cases pieces and three fixture headers (see "The test suites"): credit, bounds, hosts and connections, consensus over the transport, rotation, lane fetches; `groups_test.cc` keeps `main` and the case table (129) |
| `test/worker_test.cc` | 3,281 | Split into six pieces by the Worker's modes (see "The test suites"); `worker_test.cc` keeps `main` and its mode table (52) |
| `test/consensus_test.cc` | 2,150 | Split into five pieces by Core mechanism (see "The test suites"); `consensus_test.cc` keeps `main` (32), and `tools/mutants.sh` compiles every `consensus_test*.cc` |
| `test/transport/rpc_host_test.cc` | 2,146 | Kept whole: the RPC lane on Bulk (rpc-lane.md, On Bulk), one mechanism's cases |
| `test/driver_close_test.cc` | 1,897 | Kept whole: the close (D8) and the lazy close, one protocol's cases |
| `test/transport/admission_nodes_test.cc` | 1,889 | Kept whole: node admission and removal (admission.md), one mechanism |
| `test/transport/peers_test.cc` | 1,682 | Kept whole: four end-to-end scenarios of Peers over TLS, sharing one fixture |
| `test/driver_test.cc` | 1,416 | Kept whole: the Driver's calls, one class's contract |
| `test/read_lease_test.cc` | 1,318 | Kept whole: read leases (read-lease.md), one mechanism |
| `test/transport/connection_test.cc` | 1,298 | Kept whole: the host connection (connection.h), one class |
| `test/membership_test.cc` | 1,109 | Kept whole: membership changes (D1-D9), one mechanism |
| `test/transport/rpc_test.cc` | 1,063 | Kept whole: rpc.h's rules and the model's mutants, one header's contract |

## The test suites

The three suites are cut along their fixtures and scenarios, by moves only (`tools/split_check.py`
at the base passes). Each suite is one ctest target over several sources, so `ctest -N` lists the
same tests: `consensus_test.cc`, `worker_test.cc` and `groups_test.cc` keep `main` and its dispatch,
each piece defines the cases it holds, and a support header holds what several pieces share. A
shared fixture sits in a detail namespace (`consensus_test_detail`, `worker_test_detail`,
`groups_test_detail`), each non-template function or variable `inline` there (one definition
across the pieces, and the check counters stay one object); the cases are defined at namespace
scope and declared once at the end of the support header, which is what `main` calls. A struct
only one piece uses stays in that piece, in an anonymous namespace.

### consensus_test

| File | Lines | Holds |
|---|---|---|
| `consensus_test.cc` | 32 | `main` |
| `consensus_test_support.h` | 243 | the check counters, `TestCore`, `config`, `Host`, `Network`, `append_to`, the checkpoint fixture |
| `consensus_test_protocol.cc` | 376 | persistence barriers, pre-votes and CheckQuorum, replication, reads, late and stale answers |
| `consensus_test_membership.cc` | 522 | membership formats and scripts, retirement, leadership transfer, witnesses, founding, limits by position, learners |
| `consensus_test_checkpoint.cc` | 206 | local checkpoints: compaction, replication past a boundary, healing, semantic recovery |
| `consensus_test_snapshot.cc` | 350 | portable snapshots: descriptors, installation, timeouts and the sender's correlation, pacing, retries and fan-out |
| `consensus_test_recovery.cc` | 498 | bounds, the real journal and Store, repair, reordered crashes, admission and footprint plans, delivery bytes |

### worker_test

| File | Lines | Holds |
|---|---|---|
| `worker_test.cc` | 52 | `main` and its modes |
| `worker_test_support.h` | 325 | the check counters, `FaultIO`, `SnapshotFixture`, the limits, `binary_transfer_integration` |
| `worker_test_terminal.cc` | 415 | the terminal and completion regressions (`--terminal-regressions`, `--completion-regressions`) |
| `worker_test_turns.cc` | 453 | the real Worker, packs, failures, initialization, follower batching, API guards, receiving, records |
| `worker_test_checkpoint.cc` | 501 | local checkpoints: crash and progress, protocol timers, cancellation, retained funding, repair, faults |
| `worker_test_install.cc` | 613 | incoming snapshots: reception, validation, policy, installation, reopening, admission, rejoin |
| `worker_test_transfer.cc` | 396 | snapshot sources and transfers: owned sources, verification progress, windows, channel validation, codec |
| `worker_test_lease.cc` | 630 | read leases: the follower batch guard, cover, slots, held chains and installs |

### groups_test

| File | Lines | Holds |
|---|---|---|
| `transport/groups_test.cc` | 129 | `main` and the case table |
| `transport/groups_test_support.h` | 541 | the fixture directory and step log, `Loop`, `Host`, `Beats`, `Stalls`, `until`, `RawPeer`, `Gate` |
| `transport/groups_test_probes.h` | 415 | hang diagnostics: `Watchdog`, stack dumps, `LoopProbe`, `KernelProbe`, socket state |
| `transport/groups_test_cluster.h` | 448 | `Node`, `GroupSink`, `Cluster`, commit and checkpoint helpers over the transport |
| `transport/groups_test_credit.cc` | 458 | credit: the reader, refill, credit owed, owe order, the receive bound |
| `transport/groups_test_bounds.cc` | 570 | threads, the upload bound, the feed's scan, order, budgets, the post bound |
| `transport/groups_test_hosts.cc` | 422 | joiner, lagging, relayout, identity, leftover frames, reconnect |
| `transport/groups_test_consensus.cc` | 233 | the Driver's groups, install, quiescence |
| `transport/groups_test_rotate.cc` | 236 | rotation during install's transfer (`rotate-*`) |
| `transport/groups_test_fetch.cc` | 508 | lane fetches alongside consensus, the leader's slow sync |

`fetch_alongside` has a default argument, so its declaration sits in `groups_test.cc`, not in the
support header (a definition may not repeat a default its header gave).

The non-moves: each shared function or variable gained `inline`; the cases left their anonymous
namespace for external linkage and gained a declaration in the support header; the `using namespace`
lines of the old file sit once, in the support header, and each piece says
`using namespace <suite>_detail;`, which changes no lookup the old anonymous namespace gave.

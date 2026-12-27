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
code), so it stays. The timing of the benches at both commits is in the journal of split-consensus.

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
| `test/transport/groups_test.cc` | 3,874 | Split in split-consensus-tests, by topic: flow and bounds (credit, refill, backlog, owe-order, receive-bound, post-bound, budgets, scan, order), connections (reconnect, relayout, identity, joiner, lagging, leftover), rotation (rotate-*), and consensus over the transport (driver, upload, install, fetch-alongside-*) |
| `test/worker_test.cc` | 3,281 | Split in split-consensus-tests, by topic, along its modes: leases, checkpoints and installs, snapshot sources and transfers, terminal and completion regressions |
| `test/consensus_test.cc` | 2,150 | Split in split-consensus-tests, by Core mechanism, with tools/mutants.sh compiling its pieces |
| `test/transport/rpc_host_test.cc` | 2,146 | Kept whole: the RPC lane on Bulk (rpc-lane.md, On Bulk), one mechanism's cases |
| `test/driver_close_test.cc` | 1,897 | Kept whole: the close (D8) and the lazy close, one protocol's cases |
| `test/transport/admission_nodes_test.cc` | 1,889 | Kept whole: node admission and removal (admission.md), one mechanism |
| `test/transport/peers_test.cc` | 1,682 | Kept whole: four end-to-end scenarios of Peers over TLS, sharing one fixture |
| `test/driver_test.cc` | 1,416 | Kept whole: the Driver's calls, one class's contract |
| `test/read_lease_test.cc` | 1,318 | Kept whole: read leases (read-lease.md), one mechanism |
| `test/transport/connection_test.cc` | 1,298 | Kept whole: the host connection (connection.h), one class |
| `test/membership_test.cc` | 1,109 | Kept whole: membership changes (D1-D9), one mechanism |
| `test/transport/rpc_test.cc` | 1,063 | Kept whole: rpc.h's rules and the model's mutants, one header's contract |

The three files marked "split in split-consensus-tests" are suites over several mechanisms; their splits move shared
fixtures into a support header and add translation units to the same targets, so `ctest -N` lists
the same tests. They are the follow-up quest split-consensus-tests, not part of the class restructure above.

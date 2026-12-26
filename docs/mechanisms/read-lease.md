# Read lease

With `Timing::lease_drift` set, a member holds a read lease: an end time, on its own clock, until
which it may answer reads from its applied state without a round. Every lease ends before any
leader of a later term can be elected, for clock rates within the drift bound, and covers state
that holds every write acknowledged before the lease's anchor. `Core::lease_until(applied)` (also
`Worker::lease_until`) answers it: the Core time until which state at `applied` may be served, 0
for none. With `lease_drift` 0, the default, nothing below changes but the wire fields (Wire
cost). The Driver refuses `lease_drift` (Clock).
The design is Detent's `docs/design/voter-read-freshness.md`, "Lease" (D189, D192).

At the leader answers are linearizable. At a follower they are bounded-stale: an answer holds
every write acknowledged more than (E - d) / (1 + rho) = 988 ms of real time before it.

## The bound

`E` is `election_min`, `rho` is `lease_drift` / 10^6, `d` = 2 ms (the host clock's truncation to
ms and the check's rounding). For E = 1,000 ms and rho = 1%:

```
leader:   U_L = s_q + l_L,        l_L = floor((E - d)(1 - rho) / (1 + rho)) = 978 ms of its clock
follower: U_F = a + remaining - d,  at most l_F = l_L - d = 976 ms of its clock
staleness: an answer misses at most the writes acknowledged (E - d) / (1 + rho) = 988 ms before its end
```

A voter that stepped a frame sent at `s` grants no pre-vote or untransferred vote before real time
`s + (E - d) / (1 + rho)` (the vote guard, below). A quorum answered appends sent at or after
`s_q`, so no leader of a later term exists before that instant, except by a transfer, during which
no lease of the term holds. `l_L` on a clock at most `1 - rho` slow ends no later; a follower's
lease ends `remaining - d` after its answer `a`, which precedes the granting step, so it ends no
later either. Message delay is not in the bound: a late append or answer only moves an anchor
earlier.

`lease_drift` is invalid at 10^6 or more, with `quiesce` (a leader at rest grants nothing), with
`Flow::pipeline` above 14 (the follower's ring must hold a round trip's answers) and with
`election_min` at or below `d`; the Core's constructor throws "invalid read lease timing".

## Anchors

Leader: it records each append it sends while `reads_at_commit()` holds and it has a start nonce:
the send time `s` and its commit index `C` (`Flight::recorded`). A voter's answer in the term,
naming the leader's start, to a recorded append (a keepalive included) makes `(s, C)` that
voter's anchor if newer. `s_q` is the quorum-th newest among the leader's own `(now, commit)`,
counted only while it is a voter of the membership in force, and each voter's anchor; the lease
is `U_L = s_q + l_L` over `applied >= C_q`. None while `reads_at_commit()` is false (a lone voter
too: leased at once with its NoOp deferred, else once its NoOp commits), during a transfer, or
past `U_L`.

Follower: each answer it sends its leader goes into a ring of 16 per (term, leader): the leader's
start, the rpc and the Core time of the step (`a`). Only an rpc's first answer does: an append at or
below the newest rpc it answered of that start, a duplicate or a reordered one, answers after the
answer the leader may have counted, so it joins nothing. Each append carries a grant
`lease{echo, remaining, index}`: the newest rpc of this start the follower answered, `U_L - now`
at the sending step (0 without a lease), and `C_q`. The follower takes it only from its current
leader in its term, with `(start, echo)` in its ring and `remaining > d`, capped at its own `l_L`,
and adds the entry `(index, a + remaining - d)`. The anchor is its own answer, not the grant's
arrival, so a grant queued behind a stall extends nothing past what held when it last spoke.

An rpc is named by `(start, token)`: a reopen restarts the token counter, so a token alone would
credit a late answer to the previous incarnation's append. AppendResponse carries the answered
request's `start`.

## Clock

Consensus reads no clock. The host gives the Core its time: `Tick::now`, and `Receive::at`, the
host's clock read after the frame was decoded (`PeerOptions::clock` stamps at the reader). The host
ticks before Start: the start guard stamps `contact` at the last Tick's time. With a lease the Core
steps every input at `max(now, its time)`, and a Tick earlier than a frame stepped since still
drives heartbeats, CheckQuorum and elections. A frame's time moves the clock without a drive, so
`next_deadline()` keeps every deadline the last drive did not pass: one a frame passed is due at
once. Without a lease `Receive::at` is ignored and only Ticks move the clock, as before. A Worker
that holds a follower's appends while a batch persists (D15) steps them at the newest receipt
among them; `Worker::held()` reports how many Receives it holds now (one per sender).

The clock must be monotonic and count system suspend, with a rate within `rho` of real time:

| Platform | Clock | Why |
| --- | --- | --- |
| Linux | `CLOCK_BOOTTIME` | `CLOCK_MONOTONIC` (`steady_clock`) stops during suspend: a leader suspended 2 s would wake leased |
| macOS | `CLOCK_MONOTONIC_RAW` | counts sleep, "unaffected by frequency or time adjustments" (`clock_gettime(3)`); not `CLOCK_UPTIME_RAW` (libc++'s `steady_clock`), which stops in sleep |
| FreeBSD | `CLOCK_MONOTONIC` | "increments in SI seconds, even while the system is suspended" (`clock_gettime(2)`) on every supported release; not `CLOCK_UPTIME`, which counts "while the machine is running", nor `CLOCK_BOOTTIME`, an alias of `CLOCK_UPTIME` on 13.x (`sys/_clock_id.h`) |

The Driver serves no read leases: its Ticks and frames read its Scheduler's clock, `steady_clock`
or a cycle counter calibrated against it, which stops in suspend on Linux and macOS. `Driver::open`
throws `std::invalid_argument` for a group with `lease_drift` until it takes a clock from the table;
a host that wants leases steps Workers itself on one (Detent does).

A crystal (about 100 ppm) slewed by NTP (at most 500 ppm on Linux) stays within 600 ppm; 1% costs
20 ms of the lease. A clock that stops while real time passes beyond what it counts (a guest
paused by a hypervisor that does not advance its clock) breaks every lease.

## Lifecycle

Leader:

| State \ event | `reads_at_commit()` becomes true | Voter answers a recorded append sent at `s` | Append sent | Time reaches `U_L` | Membership in force changes | Leaves leadership | Transfer starts | Transfer aborts | `lease_until(A)` |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Unconfirmed (`reads_at_commit()` false) | Lapsed; a lone voter Held | (none recorded) | not recorded; grants 0 | (none) | stays | Off | Void | (none) | 0 |
| Lapsed (`U_L <= now`) | (done) | anchor kept; Held if `U_L > now` | recorded; grants 0 | (none) | `s_q` over it | Off | Void | (none) | 0 |
| Held (`U_L > now`) | (done) | `U_L` recomputed | recorded; grants `U_L - now`, index `C_q` | Lapsed | recomputed, may lower `U_L` | Off | Void; TimeoutNow waits for `s_g + E - d` | (none) | `U_L` if `A >= C_q` |
| Void (transfer) | records from here on | anchor kept, no lease | recorded only while `reads_at_commit()`; grants 0 | (none) | recomputed, no lease | Off | (in it) | no TimeoutNow left: Unconfirmed or Lapsed; one left: steps down, Off | 0 |

Entering leadership enters Unconfirmed, or Lapsed (a lone voter Held) when `reads_at_commit()`
already holds. `s_g` is the newest `s_q` the leader granted with: `grant()` raises the TimeoutNow
wait to `s_g + E - d`, at least `(E - d) / (1 + rho)` of real time after `s_g`, which every lease
granted ends before. A reopen as leader waits `E - d` from its Start: its previous incarnation's
grants are unknown.

Follower:

| State \ event | Grant from current leader and term, `echo` in ring, `remaining > d` | Any other grant | Answer sent to leader | Time reaches an entry's `U_F` | Term, leader or role change; `Gone`; `LeaderGone`; Start | `lease_until(A)` |
| --- | --- | --- | --- | --- | --- | --- |
| Empty | entry added if `U_F > now`: Held | nothing | ring add | (none) | ring cleared | 0 |
| Held | entry added unless another dominates it; those it dominates dropped | nothing | ring add | entry dropped | Empty, ring cleared | largest `U_F` with `index <= A` |

The ring and entries are keyed by (term, leader) and cleared at the first answer or grant under
another pair; while `Gone` or `LeaderGone` has dropped the leader, lookups answer 0. The same
leader speaking again in its term finds them: each entry still ends by its own anchor.

An entry dominates another with an index at or below its own and an end at or after it; a
dominated entry never answers a lookup. The live entries form a staircase, index and end both
rising, kept sorted by index; a lookup is a binary search, so a follower whose apply trails the
newest grant answers from an older entry.

Vote guard, at every member: with a lease, `heard_from_leader()` holds while leading and for
`election_min` after `contact`, the newest of a current leader's frame stepped, the member's
Start (a reopen included) and its last instant as leader. Pre-votes and untransferred votes are
refused while it holds, and a lone voter's own ballot waits for it: X5's election at Start, due at
once without a lease, is due at `contact + election_min`. A lone voter at term 0 answered no leader,
so no lease rests on it: a fresh group's voter leads at once.

| State \ event | Leader's frame stepped | Start, reopen | Leaves leadership | `Gone`, `LeaderGone` | Time reaches `contact + E` | Pre-vote, untransferred vote |
| --- | --- | --- | --- | --- | --- | --- |
| Leading | (not a follower) | (none) | Guarded, `contact = now` | (not a follower) | (none) | refused |
| Guarded | `contact = now` | `contact = now` | (none) | leader dropped, lease Empty, `contact` kept | Open | refused |
| Open | Guarded | Guarded | (none) | leader dropped, lease Empty | (none) | granted as without a lease |

A transferred vote bypasses the guard; no lease of the term holds once a TimeoutNow left, since an
abort after one steps the leader down.

## The lease step

A persist takes hundreds of milliseconds on a slow disk. While one is outstanding a Core steps
nothing (`busy()`), and the Worker also waits on its own storage (maintenance, a checkpoint) and on
completions it has not stepped. A frame it cannot step is refused (`Busy`): the host keeps it, and
with it every later frame of its connection (Peers::admit holds one input each, and ends its pass
at a refused one). Under steady writes
a follower would then answer, and take grants, only between persists, and a leader would credit
answers only between its own: with one flight at a time (pipeline 1) an anchor ages by a flight's
whole cycle, past `l_L` at 300-600 ms persists.

So with a lease one rule, in `Worker::submit_retained`, decides every frame the Worker cannot step
now, because it waits or because its sender's held frame is ahead of it:

1. Its lease part is stepped at once (`Core::lease_step`, with an empty output batch). A frame whose
   full step needs no storage is stepped whole there: a pre-vote (answered, never changing the
   term), and a read's index request or its answer in a term at or below the node's (one of a later
   term raises the term, which persists).
2. A frame with nothing else left is done: Accepted, and it holds nothing.
3. Any other is held: Accepted into its sender's slot, one frame per connection, replacing the frame
   there, whatever the kinds. Its connection reads on.
4. The Worker steps a held frame whole at its first turn that does not wait (`waits()` false),
   before it issues another checkpoint or source operation (`submit_held`). Refused there for
   storage (`Pressure`), it is dropped, as if lost on the wire.

A frame is refused (`Busy`, the host keeps it and its connection waits) only while the Worker is
not ready or its output still waits for the host: the host takes the output first, and the lease
step's answer joins an empty batch.

A replaced frame was never stepped whole, so dropping it is a message lost on the wire: its lease
part was stepped at its arrival, and its sender recovers as from any loss. So a held frame never
holds its connection while the Worker waits, for a persist or for a checkpoint's seconds, and the
newest frame of each sender is the one stepped. What a drop costs, by the dropped frame:

| Dropped | Its sender recovers |
| --- | --- |
| An append (entries, a commit to learn) | the leader resends after `rpc_timeout`; a newer append of its term carries the commit, and the log check the newer one fails rewinds it |
| A completing success | the leader's flight times out after `rpc_timeout` and is resent |
| A failure | the newer answer from the same peer tells the leader where it stands |
| A TimeoutNow | the transfer aborts; with a TimeoutNow out the leader steps down (Lifecycle) |
| A VoteRequest | the candidate's next election timeout |
| A vote or pre-vote answer, Gone | the next election timeout or leader change |
| An InstallRequest, an InstallRequestResponse | the follower sends its InstallRequest again each heartbeat until answered (`ask_install`) |
| A SnapshotResponse | the leader's `snapshot_timeout` releases the transfer, and the next starts over |
| A read frame of a later term | the follower's forwarded read expires `election_max` after it left, refused NotLeader |

Read frames, the ones a host sends most often, never drop anything: they are done at the lease
step. A leader admits a read at its lease step; while it persists its probe rides the next
keepalive, and the read completes there too (Reads while persisting).

`D` is the durable log's last index this log shares. No answer acknowledges past it: an answer at
arrival acknowledges `min(v, D)`, where `v` is what the frame verifies (its `previous` plus the
entries it carries that the log holds), and a refusal acknowledges nothing. A full step answers at
once what its batch leaves durable (the rpc's first answer, `success`, `matched = f - 1` for a
batch replacing the log from `f`) and the whole answer after the batch persists.

| Persist state | The Worker waits on | `D` |
| --- | --- | --- |
| Idle | nothing: a frame is stepped whole | the last index |
| Own batch persisting | the Core's batch, replacing the log from `f` | `f - 1` |
| Commit persisting | the Core's hard state alone: a commit, a term, a vote | the last index |
| Maintenance | a maintenance operation's IO (reclaim, compaction), maintenance or a timer owed, a completion or application to step; the Core idle | the last index |
| Checkpoint preparing | the checkpoint's IO up to its cutover (application, verification); the Core idle | the last index |
| Checkpoint captured | the capture's persistence, from the cutover through its bundle and publication: the Core busy, no log mutation | the last index |
| Install persisting | the Core's install | none: no lease part, so every frame is held, each later one replacing it, and answered after |

A state's column applies while the Worker waits (`waits()`). While a checkpoint or source operation
is out and the Worker owes nothing (no maintenance due, the Core idle), it does not wait: a frame is
stepped whole, as when idle, and its batch persists after the operation.

A compacted follower (a checkpoint's base above 0) steps the same frames in each state: a frame whose
`previous` lies below the base is refused with the base at its lease step, as its full step would.

A follower's frames from its leader, in a term already durable:

| Frame | Idle | Own batch persisting | Commit persisting, maintenance, checkpoint preparing or captured | Why safe |
| --- | --- | --- | --- | --- |
| Keepalive: `previous` 0, no entries, commit 0, a grant | stepped: answered at once, `matched` 0; compacted, the refusal with the base | answered at once, `matched` 0; compacted, the refusal with the base; done | the same | acknowledges nothing |
| Heartbeat, no commit to learn | stepped: answered `v` at once | answered `min(v, D)`; done when `v <= D`, else held | answered `v`; done | capped at `D` |
| Heartbeat with a commit to learn | stepped: answered `v` at once; the commit persists | answered `min(v, D)`; held, the commit persists after | answered `v`; held | capped at `D`; a commit is not acknowledged |
| Append with entries to add | stepped: answered `f - 1` at once, whole after its batch | answered `min(v, D)`; held | answered `v`; held | capped at `D`; the whole answer after its batch |
| Append, every entry present | stepped: answered `v` at once | answered `min(v, D)`; done when `v <= D` and nothing to learn, else held | answered `v`; done when nothing to learn, else held | capped at `D` |
| Resend after `rpc_timeout`, its first held | (nothing held) | as its kind; not done, it replaces the first | the same | the first's lease part was stepped; the resend's step does all of its |
| A later append of the held one's term, covering it or not (the next flight, a heartbeat past it) | (nothing held) | as its kind; not done, it replaces the held one, dropped | the same | the dropped one was never stepped whole: a message lost, resent after `rpc_timeout` |
| Append failing the log check: past the log, a term mismatch | stepped: the refusal answered at once | without entries the refusal answered at once, with entries nothing (a held frame may extend the log); held | the same | a refusal acknowledges nothing |
| Append below the base: `previous` under it, or at it with another term | stepped: the refusal with the base answered at once | without entries the refusal answered at once, done (its full step adds the same refusal, and the base only rises); with entries nothing, held | the same | a refusal acknowledges nothing |
| A later frame of a connection whose frame is held | the Worker idle otherwise: as if it waited, so done or replacing until the held frame steps at the next turn | as its kind | the same | link order: only a done frame passes the held one, and its whole step is its lease part; a frame replaced is lost |
| A pre-vote; a ReadIndexResponse or ReadIndexRequest of a term at or below the node's | stepped | stepped whole: answered (a pre-vote by the vote guard), a read's answer recorded (ReadReady once applied) or refused; done | the same | needs no storage |
| Any other: a vote, TimeoutNow, InstallRequestResponse, Gone, a read frame of a later term, a frame of a term not yet durable (an append of it too, which has no lease part) | stepped | no lease part; held, replacing the held one | the same | answered by its full step only |

The grant rides on every append and is taken at the lease step, whatever the frame's verdict, as is
the vote guard's contact. A witness steps the same frames, but one that changes its truncation
bound is not done (a keepalive drops it to 0 until the next append reports it): it is held, and the
leader's next append replaces it.

A leader's frames, the same in each persist state (it acknowledges nothing, so `D` does not enter;
a credit anchors at the send of a frame the peer answered):

| Frame | Idle | Own batch or commit persisting, maintenance, checkpoint |
| --- | --- | --- |
| A keepalive's answer | stepped: credited | credited (CheckQuorum's contact, `echo`, the anchor, its probe); done |
| An early answer (`matched != through`), or another probe's | stepped: credited | credited; done |
| The answer completing a flight (`matched == through`) | stepped: credited, `matched`, the commit it allows, the next flight | credited; held, stepped whole after |
| A failure for a flight in flight | stepped: credited, rewound, resent | credited; held |
| A superseded success acking no probe and nothing new, a superseded failure, an answer from a peer it no longer replicates to | stepped | credited; done |
| Another superseded success | stepped: acknowledged | credited; held |
| A later answer from the held one's sender, a success or a failure | (nothing held) | credited; replaces it |
| A pre-vote; a ReadIndexRequest of a term at or below its own | stepped | stepped whole: refused, or the read admitted, its probe on the next keepalive; done |
| Any other: a vote, SnapshotResponse, InstallRequest, a frame of another term | stepped | no lease part; held, replacing the held one |

What a leader sends while it waits. With its own batch or a commit persisting: a keepalive to every
peer each heartbeat (`lease_heartbeat`; `next_deadline()` reports the heartbeat), the snapshot
keepalive's frame (`previous` 0, no entries, commit 0, its grant) carrying its durable commit, and
nothing else of `drive` (no entries, CheckQuorum or commit). In every state a peer whose flight has
been out a heartbeat hears a keepalive each heartbeat. Its answer anchors at its send.

On Worker storage, while a maintenance or checkpoint operation is outstanding, a turn steps by what
the Worker owes:

| The Worker owes | Core | A turn steps |
| --- | --- | --- |
| Nothing | idle | a maintenance Tick: `drive` as usual |
| An application | idle | the application at once (it needs no storage); a maintenance Tick at the next turn |
| A persist, a completion, or a checkpoint's captured persistence | busy | a Tick, which a busy Core steps as `Core::lease_tick`: a leader's keepalives each heartbeat |
| A checkpoint's cutover: from its application's seal to its capture, the capture persists first | idle | `Core::lease_tick` itself: the clock and a leader's keepalives each heartbeat (`lease_heartbeat`), nothing of `drive` |
| Output the host has not taken | either | nothing until the host takes it |

Once the operation ends, a turn steps the frames held while it was out, when the Worker no longer
waits, before it issues the next checkpoint or source operation.

An owed application left to wait out the operation would hold every Tick with it: a leader would
send nothing for the operation's length, and its applied index would trail the commit its answered
frames carried, which its lease needs (`applied >= C_q`). `runnable()` reports it. Without
`lease_drift` it waits for the operation's end, as before.

So anchors and grants age by a heartbeat and a round trip, not by a persist or a checkpoint:
`test/append_overlap_test.cc` holds every storage operation 300-600 ms under a write every 20 ms,
its `checkpoint` arm has every node, the leader too, take checkpoints while the writes flow, and its
`reads` arm has each follower read every 20 ms.

The slot, per connection:

| Slot \ event | A done frame | A frame not done | The Worker not ready, or its output waiting | The Worker's first turn that does not wait | Crash |
| --- | --- | --- | --- | --- | --- |
| Empty | Accepted | held, Accepted | refused (`Busy`) | nothing | nothing |
| Holding a frame F, any kind | Accepted; F stays | held, Accepted; F dropped | refused (`Busy`) | F stepped whole; refused for storage, dropped | F lost, as on the wire |

How long a frame stays held: as long as the Worker waits, which is the rule by which it refuses a
frame without a lease (`waits()`). It waits while the Core persists or a completion or application
is owed, while maintenance is owed, and through a checkpoint's captured persistence, from its
cutover through its publication. Under steady writes a leader's completion is followed at once by
its staged batch's persist, so a slot can wait out back-to-back persists and a checkpoint's captured
phase: several storage operations, not one. It never waits out checkpoint preparation or a source
read, which the Worker issues only after its held frames. The lease does not age by it, since each
frame's lease part was stepped at its arrival, but replication does: a held completing answer holds
the leader's commit. `test/append_overlap_test.cc`'s `checkpoint` arm bounds the leader's commit
stall through its own checkpoint by twenty of the slowest operations, one checkpoint's bound. A
tighter bound would step the slot at each completion, before the Core takes its staged batch.

With follower batching (D15) the leader's slot is D15's chain: appends with entries that continue
it, while the Core persists and within the batch bounds, stepped as one Receive; a frame not done
that does not chain is refused. Without `lease_drift` nothing else here runs: the Worker refuses
what it cannot step, and D15 holds its chain. The chain steps by rule 4 too, at the first turn that
does not wait: stepped while the Core persists, a checkpoint's capture included, it would be held
again at once, a turn that steps nothing yet reports work left (`runnable()`), and the host's loop
would spin. `worker_test --lease-held`'s "held chain, capture" row holds a chain through a
follower's capture.

Crashes. A follower that crashes with a batch outstanding acknowledged at most `D`, durable before
the batch, so its restart from disk holds every entry it acknowledged, and nothing committed on an
answer it could not keep. Its held frames are lost, as frames on the wire. Its vote guard runs from
its Start, after every answer it sent, so it grants no pre-vote or untransferred vote before a lease
anchored on those answers ends; its own lease state starts empty. A leader's keepalive carries its
durable commit and nothing it has not persisted; a leader that crashes loses only anchors in memory,
and its restart waits `E - d` before a TimeoutNow, as for any reopen.

## Reads while persisting

A ReadIndex read (follower-read.md) needs no storage at any step: its admission, its probe, the
answers that confirm it, its completion and its deadline. Each runs where the lease step runs, so
under steady writes a persist delays none of them. The Core takes the `Read` itself only while
nothing persists (`Reject Busy` otherwise), as before. The Worker steps the lease step only with
leases (`lease_drift`): without them a busy leader holds the answers, and its reads, until the
persist ends (D15).

| Path | Without this rule | The rule |
|---|---|---|
| Probe sent | a read admitted at a persisting leader's lease step sends its probe at the drive after the persist; a keepalive carries no probe | a keepalive carries the newest probe its peer has not answered |
| Probe answered | `acknowledge_read` runs at the answer's full step: an answer completing a flight is held until the persist ends, a keepalive's answer is done and confirms nothing | `credit_answer`, the answer's lease part, confirms the probe: an answer of the term echoing this start, a success or a refusal (a compacted follower refuses a keepalive with its base) |
| Completion | `ready_reads` returns while busy: a leader answers no confirmed forwarded read, a follower completes no answered read, an `Applied` while persisting completes none | it runs while persisting (not during an install): at a leader's lease step of an answer, at a read frame's, and at an `Applied` |
| Read limit | one answer confirms the one read whose probe it echoes, oldest first: a read every 20 ms per follower against a frame per heartbeat fills `limits.reads`, and the leader refuses `Busy` | an answer to probe `p` confirms every read whose probe is at or below `p`; the probe sent is the newest |
| Deadline | `expire_reads` runs only at a drive: a persisting follower refuses past `send + election_max` | a busy Core's Tick (`lease_tick`) expires reads, and `next_deadline()` reports the deadline while busy |

Why each is safe. A read is admitted at the commit index and takes a fresh probe from the token
counter, which only rises within a start. A frame carrying probe `p` left after `p` was taken, so
after every read whose probe is at or below `p` was admitted. An answer confirms the leader's term
at the answerer when it carries that term and echoes this start, a success or a refusal: it
answers a frame of this start, and a frame of an earlier term of the same start carries a probe
below every read of this term, which confirms none. An answer echoing another start confirms
nothing: after a leader reopens its closed term (a new start, its tokens from zero), a delayed
answer to the previous start's probe `p` predates the new start's reads whose probes are at or
below `p`, and the other voters may have elected a later leader since. Without a start nonce every
start echoes 0 and none is told apart; the host gives one (the Driver does). Completion reads only
the applied index and the read's index, and sends a `ReadIndexResponse` or a `ReadReady`: nothing
it releases depends on the persist outstanding.

Under `test/append_overlap_test.cc`'s `reads` arms (each follower reads every 20 ms) every read
the followers' Cores took completed, none refused; before, 4 of 7, 6 of 52, 2 of 138 and 5 of 159.
What remains is the follower's apply: a read completes once its follower has applied the leader's
commit at arrival, which at 300-600 ms persists can take two of the follower's persists. The arms
fail unless at least 95% of the reads taken are ready within `election_max`, the read's deadline,
and print the share within `l_L`: at seed 20261213 6 of 9 and 107 of 126 at 300-600 ms, all at
100-200 ms.

## Wire cost

No message is added. Every AppendRequest carries the leader's start and the grant, with
`lease_drift` 0 too: 32 bytes
(start, echo, remaining, index, each 8). Every AppendResponse carries the answered start: 8 bytes.
The control frame bound grows from 76 to 108 bytes.

## Tests

- `test/read_lease_test.cc` (`consensus_read_lease_test [CASE]`): one case per lifecycle transition,
  on a cluster with per-host clock rates and latency.
- `simulation_test`'s lease seeds: clocks within 1% (a leader at +1%, a follower at -1% among
  them), frames stepped at receipt, stalls, restarts and reopens, partitions, membership changes,
  transfers, Gone and LeaderGone reaching part of the group, TimeoutNows and votes delivered at
  once; oracles fail a lease held after a later term's election, and a leased member missing a
  write acknowledged before its anchor.
- `driver_test lease_refused`: `Driver::open` refuses `lease_drift` and leaves no row.
- `test/read_lease_test.cc` `overlap`, `overlap-leader`, `overlap-crash`, `overlap-answer`,
  `keepalive`, `lease-table`, `leader-answers`: the lease step by value. An answer during a
  persist acknowledges the durable log only, grants taken at once; a leader persisting 1.5 s keeps
  every lease; a follower crashing mid-persist acknowledged none of it; a persisting leader holds
  the answers that complete its flights, credited at arrival, and steps them whole one per persist
  end. `lease-table` checks the follower table row by row in each persist state (answer and done),
  at base 0 and at a compacted base, a witness's keepalive, and the frames stepped whole (a
  pre-vote, read frames; one of a later term not); `leader-answers` checks the leader table and a
  read admitted while persisting; `guards` checks the clock of a frame's lease step and of its full
  step.
- `worker_test --lease-cover`, `--lease-slot` and `--lease-install`: the slot by value. A held
  frame gives way to any later frame not done from its sender: an append of its term or another, a
  TimeoutNow, an answer of either outcome; read frames and pre-votes are stepped whole at once and
  pass it; the slot holds while the Worker waits on its own storage with the Core idle,
  while a checkpoint prepares and while its capture holds the Core (a redundant held resend gives
  way to the next flight, and a keepalive behind it is answered at once); a done frame frees its
  link, a compacted follower's keepalive included; another sender takes its own slot; only a done
  frame passes a held one; a held frame waits while the Worker's output does and steps whole once
  the Worker can; a persisting leader holds answers the same way; a leader whose maintenance
  operation starts with an application owed steps it at once, then sends each peer an append each
  heartbeat and holds its lease while the operation is outstanding, and so does a leader owing its
  checkpoint's cutover; during an install a held append steps whole once the image is active, at
  turns ticking below its receipt, and the vote guard runs from its receipt.
- `test/append_overlap_test.cc` (`consensus_append_overlap_test [min max]`): three Workers on
  faultfs, every storage operation (persists and maintenance) held 300-600 ms, steady writes,
  measured 10 s from the leader's first lease: every append without entries answered on arrival,
  the leader's lease never lapsing and aging by less than three heartbeats, a follower's lease
  left after every grant, and every write taken applied everywhere once the writes stop. Its
  `checkpoint` arm has every node take two checkpoints in the window, the second from a compacted
  log, and measures 10 s past the followers'; its `reads` arm has each follower read every 20 ms.
- `test/read_lease_test.cc` `read-answers`, `read-follower`, `read-overlap`: reads while persisting
  by value. A persisting leader's keepalive carries a read's probe; a refusal or a success of
  another start confirms nothing, either of its own start confirms, answered Ready at the lease step; a
  persisting follower completes an answered read at an applied index, and at the Applied reaching
  it, and refuses one unanswered at its deadline; three reads at once are confirmed by one probe
  within a heartbeat and two round trips.
- `test/read_lease_mutants.py`: each mutant drops one rule and names the case that catches it.

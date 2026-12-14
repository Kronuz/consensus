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
among them.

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

A persist takes hundreds of milliseconds on a slow disk, and a Core steps nothing while one is
outstanding (`busy()`): the Worker refuses the frame (`Busy`) and the host keeps it, behind it every
later frame of its connection (Peers::admit holds one input each). Under steady writes a follower
would then answer, and take grants, only between persists, and a leader would credit answers and
send grants only between its own: with one flight at a time (pipeline 1) an anchor ages by a flight's
whole cycle, two follower persists and a leader's, past `l_L` at 300-600 ms persists.

So with a lease the lease part of a frame is stepped when it arrives, `Core::lease_step(const
Receive&)`, which the Worker calls for a Receive it refuses (with an empty output batch):

| Frame | Lease part, stepped at arrival | Done (Accepted) when |
| --- | --- | --- |
| Follower: its leader's append, in a term already durable | contact (vote guard, election timer), the grant, and the rpc's first answer acknowledging `min(verified, D)` | every entry present, no commit to learn, a witness's truncation bound kept (only a witness reads it), the answer whole: a keepalive, a heartbeat that adds nothing, a duplicate |
| Leader persisting, its commit funded: an answer in its term | the whole answer but its sends: CheckQuorum's contact, `echo`, the anchor credit, `matched`, its flights, pacing, a read probe's acknowledgement, a failure's rewind | always |
| Leader idle, its Worker waiting (an application or maintenance): an answer to its start, in its term | CheckQuorum's contact, `echo`, the anchor credit | a keepalive's, a flight's whose `matched != through` or other probe, a superseded failure, or a superseded success acking no probe and nothing new |

A persisting leader sends nothing for an answer: the next flight, a probe and a TimeoutNow wait for
the drive after its persist (`Persisted` steps `deliver`, `ready_reads`, `drive`, then
`advance_commit`, so the flight leaves before the commit those answers allow persists, not a persist
later), and the commit itself waits, as before, for a Core that persists nothing. That commit's
storage is held first: the Worker steps an answer whole only with a commit append funded (`fund_commit`:
the pack's next permit, which the batch's event left, or one it reserves, as a Receive's plan does);
refused one, it steps the lease part alone, as for an idle leader.

A follower's frame that is not done would hold its link (and every keepalive behind it) until the
persist ends, so the Worker keeps one: without follower batching, a leased follower's Worker holds
the first Append it cannot step whole in the D15 slot (`hold`), Accepted, and the frames behind it
are read. A later Append that covers the held one takes its place: from the same sender in the same
term, its `previous` at or below the held one's (log matching: a match there is a match below), its
entries through the held one's last, a commit as high, and the held one's read probe if it had one.
Its step then does everything the held one's would; the held one's lease part (contact, grant,
first answer) was stepped at its arrival. With one flight per peer this is the slot's whole
traffic: a heartbeat that teaches a commit, then the leader's next append (the heartbeat's whole
answer went early, so its flight is done), or an append, then its resend after `rpc_timeout`. Any
other frame keeps its `Busy`: it stays with the host for its full step once the persist ends.
Stepping a frame again changes nothing: the ring answers an rpc once, a grant already taken is
dominated.

| Held slot (no follower batching) | A refused Append, not done, covering the held one | Any other refused frame | A turn with the Core idle |
| --- | --- | --- | --- |
| Empty | held, Accepted: its link reads on | Busy | nothing |
| One Append | replaces it, Accepted | Busy | stepped whole at its receipt; refused there, dropped (its leader resends) |

With follower batching the slot is D15's chain of entry-bearing appends, as before; without
`lease_drift` it holds nothing. A refusal is answered early only for an append without entries: an earlier append still
waiting for its step may extend the log a later one checks. Without `lease_drift` nothing here
runs.

What an answer acknowledges: `D` is the durable log's last index this log shares, below an
outstanding mutation's first index, else the last index. Every answer in a durable term goes at
once when its `matched <= D` (a refusal acknowledges nothing), in a full step too; one past `D` is
sent after its batch persists, and the rpc's first answer also goes at once for the durable prefix
(`success`, `matched = D`). The leader credits that answer's anchor and, its flight still out
(`matched != through`), nothing else; the whole answer then counts toward the commit. An answer in
a term not yet durable waits for its persist, as before.

Keepalives: a leader sends a peer the snapshot keepalive's frame (`previous` 0, no entries, commit
0, its grant) each heartbeat while the peer's flight has been out a heartbeat, and to every peer
while its own batch persists; `next_deadline()` reports the heartbeat then. Nothing else of `drive`
runs while it persists (no entries, CheckQuorum or commit). Its answer anchors at its send.

So anchors and grants age by a heartbeat and a round trip, not by a persist:
`test/append_overlap_test.cc` holds every storage operation 300-600 ms under a write every 20 ms.

Crashes. A follower that crashes with a batch outstanding acknowledged at most `D`, durable before
the batch, so its restart from disk holds every entry it acknowledged, and nothing committed on an
answer it could not keep. Its vote guard runs from its Start, after every answer it sent, so it
grants no pre-vote or untransferred vote before a lease anchored on those answers ends; its own
lease state starts empty. A leader's keepalive carries its durable commit and nothing it has not
persisted; its restart waits `E - d` before a TimeoutNow, as for any reopen.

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
  `keepalive`: the lease step by value (an answer during a persist acknowledges the durable log
  only, grants taken at once; a leader persisting 1.5 s keeps every lease; a follower crashing
  mid-persist acknowledged none of it; a persisting leader steps every answer whole and sends the
  next flight as the commit persists; a steady-state keepalive is done).
- `worker_test --lease-cover`: the held append gives way to one that covers it, not to one that
  does not.
- `test/append_overlap_test.cc` (`consensus_append_overlap_test [min max]`): three Workers on
  faultfs, storage held 300-600 ms, steady writes: every append without entries answered on
  arrival, the leader's lease never lapsing, a follower's lease left after every grant.
- `test/read_lease_mutants.py`: each mutant drops one rule and names the case that catches it.

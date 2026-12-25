# The host transport: every group over two connections per peer node

A host runs one transport (`include/consensus/transport/host_transport.h`) for all its groups,
as Detent `docs/design/async-drivers.md` D10 and strata Track C D16 specify: a Control and a
Bulk connection per peer node ([host-connection.md](host-connection.md)), shared by every group
the two nodes have in common. This page describes where each connection runs, how a frame
reaches its group's loop, which frames a group admits, and how a sender orders and bounds what
it queues. `Peers` stays beside it until worker-pump-removal deletes that.

## Placement

A host runs L group loops and B bulk loops. A group runs on group loop `(slot x L) >> 12`,
`slot` being its id hashed into 4,096 slots (journal's `host_detail::slot`, the one the journal
host places its turn logs by), and a peer node's Control connection runs on the group loop its
node id places on by the same rule; its Bulk connection runs on a bulk loop (below). Each loop
has its own `Links`, which holds the connections placed on it. Nothing is looked up: every
placement is arithmetic on the id. So a group shares its loop with some peers' Control links by
design, and its journal syncs off the loop (docs/DRIVER.md, Where syncs run): a sync on the loop
would hold those links.

A dial starts on its connection's loop, so a dialed connection is born there. An accept arrives
on loop 0's listener before the peer is known; loop 0 runs its TLS handshake, which
authenticates the peer, and reads its hello, which names the lane. The connection then moves to
that lane's loop (`Connection::rehome`: the descriptor and its SSL state change loops while
nothing waits on them), where the tie-break and the reply run (`Links::adopt`). The receiving
`Links` counts the move from the moment it is posted, so it is not `drained()` while one is on
its way.

### Bulk loops: what a kernel wait on a bulk send can hold

A host runs B bulk loops (B >= 1) that carry no group. A peer node's Control connection
runs on its group loop, `loop_of_node(node)`; its Bulk connection on its bulk loop,
`bulk_loop_of_node(node)` = L + `(slot x B) >> 12`. Indexes 0..L-1 are group loops and L..L+B-1
bulk loops wherever a loop index is taken (`stats`, `link_stats`, `lane_stats`, `drained`,
`lanes_drained`); `loops()` is L, what groups place by.

Why: a send can wait in the kernel whatever the socket's mode. On macOS, `sosend` allocates its
16 KB clusters with `M_WAIT`, so a non-blocking `sendto` sleeps while the pool grows: 3.5 s on
macos-15-intel CI (consensus-macos-x86-loop-kernel-wait, spindump in `__sendto <
SSL_write < Connection::flush`). Bulk carries the large sends (fetch replies, snapshot
transfers, the RPC lane's 64 KiB chunks). On a group loop such a wait holds every group there and
every Control link there, so heartbeats stop. On a bulk loop it holds only Bulk: fetches and
transfers wait, consensus does not. The fetch reader runs on the bulk loop too, so a reader that
reads from disk holds Bulk, never a group.

Measured (rpc_host_test `fetch-stall`: a fetch reply's send held 3 s in `SSL_write` beside group
uploads, heartbeats every 100 ms, a 1,001 ms bound): with fetch replies on the group loops the
longest heartbeat gap was 3,042-3,053 ms; on bulk loops it is 102-109 ms.

What runs where:

| Work | Loop |
|---|---|
| a group, its journal turn, `Deliver`, `on_peer_limits`, `on_node_gone` | its group loop |
| a node's Control link: hellos, reads, writes, keepalive, `dead_after` | `loop_of_node(node)` |
| a node's Bulk link, its call table (`call`, `fetch`, `hold`, `handle`'s events), the fetch reader and reply | `bulk_loop_of_node(node)` |
| a group's frame for Bulk (`send(loop, Bulk, ...)`) | queued on its group loop within the send bound, posted once per flush to the Bulk link's loop |
| a Bulk frame for a group | read on the bulk loop, batched and posted to the group loop; its credit posted back |
| accepting | loop 0 reads the TLS handshake and the hello, then moves the connection to its lane's loop |

Events (each runs on the loop named; nothing crosses loops but a post):

| Event | Group loop of the node | Bulk loop of the node |
|---|---|---|
| `admit_node(node, address, pin)` (on `loop_of_node`) | pin and route | route, posted |
| `remove_node(node)` (on `loop_of_node`) | pin gone, Control aborts | posted: route gone, Bulk aborts, its call table closes at once (its calls end `not_connected` or `connection_aborted`), so a call after an `admit_node` dials anew |
| accept of a Control hello | adopt and tie-break here | - |
| accept of a Bulk hello | - | adopt and tie-break here |
| dial | Control, when a group frame waits | Bulk, when a call, a hold or a group frame waits |
| Control link fails or dies (not at `stop()`) | `on_node_gone` on every group loop | - |
| Control link closes gracefully (not at `stop()`) | redial each `redial`; `on_node_gone` on every group loop at `dead_after` with no link up | - |
| Bulk link ends | - | its calls asked again or ended (rpc-lane.md), group frames re-queued |
| `reload(tls)`, `boot(id, directory)` | posted to every loop | posted to every loop |
| `drain()`, `stop()` | posted to every loop | posted to every loop |

A host constructs `HostTransport(loops, bulk, ...)`; an empty `bulk` is refused, so every host
runs Bulk off its group loops.

`rpc_host_test bulk-loops` checks these tables row by row as values (rpc-lane.md's
`rpc_host_test` table): which loop each end's links, a call's events, the handler and the reader
run on; a call outstanding when the peer stops; node gone on group loops only; `remove_node` mid
fetch and then `admit_node`; group frames re-queued after a Bulk link ends; `stop()` and
`drain()` while a bulk loop is held in a send.
`rpc_host_test fetch-stall` holds one Bulk record 3 s inside `SSL_write` and heartbeats keep
their bound; with Bulk back on the group loop (mutant `bulk-on-group-loops`) they do not.
`bulk_loops_stress_test` runs these events at once: two hosts of L = 2 and B = 2, four workers
each making calls and fetches (up to 300 KB) both ways, numbered group frames on both lanes and
both kinds, and each host removing and re-admitting the other in four patterns; then a call each
way and 64 x 30 KB of Bulk data per group across a 128 KiB window (no credit lost); then both hosts
`stop()` while all of it runs. Every call and fetch ends exactly once, an ok echo or fetch is
byte-exact, and each (group, lane, kind)'s frames arrive in strictly rising order. CI runs it
under TSan.

## Frames

Every frame on a host connection starts with its kind:

| Kind | Bytes after the kind | Meaning |
|---|---|---|
| 1 control | group, source and destination incarnations (8 each), message | a message that goes first |
| 2 data | the same | a message within the group's credit |
| 3 credit | group (8), bytes (8) | the receiver delivered that many bytes of the group's data frames |
| 4 open | group (8), cluster, group identity, epoch (16 each), profile (32) | the group's open on this connection |
| 5 closed | group (8) | the receiver refused the group on this connection: open it again |

Integers are little-endian. Any other kind, or a credit, open or closed frame of another
length, ends the connection. `send_message` puts a Driver's `Send` on Control: an append that
carries entries is data, every other message (votes, pre-votes, heartbeats, responses,
`TimeoutNow`) is control. Bulk carries the same kinds for a group's snapshot transfer frames:
`send_transfer` puts a Driver's `SendTransfer` there as a data frame, within the group's credit,
and `is_transfer` names a received one by its RFTXFR01 magic (a Raft message starts `DTC2`), which
the host hands to `Driver::transfer` (DRIVER.md, Install).

## Receive: a batch per loop, posted once per read

The reader hands each frame to the transport synchronously. A credit frame applies on the
spot. A message frame joins the batch of its group's loop for this read; once the read's frames
are out (`Connection::on_read`, which also follows a read that fails partway, so a batch always
leaves under the connection its frames came on), each non-empty batch goes to its loop in one post, and the
reader's own loop's batch is delivered in place. The loop hands each frame to the host's
`Deliver`, which returns false when the group cannot take it now: the frame is dropped and
counted (Raft resends), exactly what D10's `reader_test` prototype assumes. The reader never
waits on a group, so a group whose admission is full never holds another group's heartbeat.

**The send bound** mirrors it. A group loop's frames for a connection on another loop wait in a
post until that loop queues them, so a connection loop held in the kernel (a bulk loop in
`sosend`) would let an open-loop sender pile memory there. So per connection and group, what is
posted and not yet queued holds what the connection's queues admit: `data_queue` bytes of data
frames (one frame when none is held) and `control_queue` control and open frames. `send` drops
past it and counts the frame in the group loop's `dropped`; the post itself carries the runs it
holds, and the connection's loop, once it queued them, posts them back to release the count
(`Loop::posted`, an entry only while frames are held). The bound equals the queue's own rule, so
it never drops a frame the connection's queue would have taken from the same post. A frame for a
connection on its own loop queues at once and holds nothing.

After delivering a batch, the group's loop sends the batch's data credit back to the
connection's loop in one post, with the count of control and open frames it took. Credit is per
connection: frames that came on a connection that has since ended return nothing, and a new
connection starts every group at zero.

**The receive bound.** Until its group loop takes them, a connection's frames for one group hold
at most what the sender may send: data within `window`, or one frame when none is held, as the
sender's credit allows; and `arriving` (256) control and open frames, a fixed byte bound since a
control frame is bounded by the node limits. The connection's loop keeps the count per group in
`Lane::arriving`, an entry only while frames are held, and the post back releases it. A data
frame past the window is a sender ignoring its credit: the connection ends (`overrun`). A control
frame past the count is refused (`flooded`), as a full group's are; the connection stays. A
frame on a connection its lane has replaced is refused, since its batch would be stale.

## Identity: the per-frame rule and the group-open exchange

A connection authenticates a peer node, not a member of one group (async-drivers Q7 (a)), so
what Peers' per-group hello checked moves to the group-open exchange, and each frame is
checked against what the receiving host stores. The host tells the transport, on the group's
loop, which groups it stores: `store(group, incarnation)` and `forget(group)`. The group's open
is the host's: the transport asks `open_of(group)` (required, as `member_of` is) when it sends
an open and when it checks one, and keeps none. A group not stored queues nothing; frames
already queued on a connection when it is forgotten still go. A host stores a group once
`member_of` answers for it: before that, every source is unnamed and admitted. `store` refuses
a zero cluster, group or epoch in `open_of(group)`, as a hello did, and storing again is how a
host says the open changed.

**The group-open exchange.** Before a group's first frame on a connection, the sender sends
the group's open: its cluster, group identity, epoch and profile fingerprint, which every
member computes alike and none of which is membership. The receiver checks it on the group's
loop, in order with the group's frames: the group opens on that connection when it is stored
and every field matches; otherwise it closes there, and the receiver answers `closed`. A group
loop keeps, per connection (node and lane), the generation it last saw and the groups opened on
it; a batch of a newer generation empties that set, and a batch of an older generation is
stale: its frames are refused and its opens change nothing. Every connection of a node and lane
lives on one loop, which posts its batches in order, and a host's connection drains only at the
peer's `close_notify`, after which it reads nothing; a replacement reads while the old link
still runs, but its groups' frames wait until the old link ends (A lane's links, below), so no
stale batch reaches a group loop. Each direction opens on its own. A sender opens the group again
after a `closed`, on a new connection, and after the host stores it again (a new epoch, say),
so a group stored late, or stored again on both ends, opens at the next frame.

**The per-frame rule (R7).** A message frame reaches the host's `Deliver` only when:

1. the host stores its group (`unstored`, answered `closed`);
2. the group's open matched on this connection (`unopened`, answered `closed`);
3. its destination is the incarnation the host holds (`misrouted`);
4. where the receiver's membership names its source incarnation, that incarnation's node is
   the connection's node (`spoofed`).

The membership comes from the host's `member_of(group, incarnation)` (required; Detent
`docs/design/async-drivers.md` D10 Identity): `Core` takes `Receive::authenticated_peer` as
authenticated. An incarnation the membership does not name (a joiner's leader, a leader a
follower lags) is admitted, and `Core` decides by term, incarnation and log: membership is never
a filter. A refused frame is counted by its reason; its data credit returns as for any other.
Until groups have a closed state (Q4), a stored group is open and the incarnation it holds is
the one stored.

What a node can still do is speak for its own incarnations in groups it shares, and for
incarnations the receiver's membership does not name yet: the async-drivers Q7 trust model, a
trusted cluster with honest faults. A credit frame changes only the receiver's own sending, so
it is not checked.

## Send: per-group queues, control first, credit

A Driver's `Send`s go to the transport on the group's loop. They collect per connection loop
and go there in one post once the running work yields (one post per connection loop per
Driver resume). On the connection's loop each group with something to send has an `Active`
record per connection: its control and data queues, its queued and uncredited bytes, and the
serial of its latest frame's open. It exists only while one of those is nonzero; its queues are
vectors that free their storage once empty. What the host owes the peer for the groups it
receives is apart from it, in the lane's `Owing`: each batch's credit and `closed`s come back to
the connection's loop as one vector of 24 B records (group, bytes, closed), a run of one group's
frames in one record, and the lane repays them in order and frees them once all are repaid.
While its connection cannot send, the records merge per group each time they double (at 4,096
at least), so a lane owes O(groups) records; a repaid prefix past half the vector is freed when
a batch joins, so a backlog that never empties holds what it owes, not all it ever owed. At most
`closes` (4,096) records owe a `closed` at once: past that a refusal goes unanswered
(`unanswered`), and the peer's next frame for that group is refused, and answered, again; a
record's credit is never dropped. Receiving builds no per-group table. An idle group keeps only
the serial of the open the connection carries.

The connection asks for frames when its own queue is out (`Connection::on_drained`), and the
transport also feeds it when a frame arrives for an idle connection. Each feed hands over up
to 64 KiB, picking in this order:

1. On Bulk, the RPC lane's small frames (rpc-lane.md).
2. A control frame, round robin across groups, after the group's open when the connection does
   not carry its latest.
3. Credit owed to the peer (window updates), coalesced per group, then the groups it refused
   (`closed`).
4. A data frame, round robin across groups that have credit: a group may have at most
   `window` of data sent and not yet credited, and one frame always fits when nothing
   is outstanding. On Bulk it alternates with the RPC lane's chunks.

A control frame so never waits behind what the lane owes, however long the backlog. Step 3 is
the lane's `Owing`, in order. Steps 2 and 4 are ready rings, FIFOs of groups
linked through their `Active` records: `control` holds the groups with a control frame, `data`
those whose next data frame fits their credit. A group joins a ring where it becomes ready (a frame queued, credit arriving, a
connection beginning or ending, which rebuilds the rings from the `Active` records), and a
feed pops one group per frame, and that one lookup gives the frame's `Active` for the rest of
its send; a group still ready goes to the back. A feed's work is O(1) per frame whatever the
groups a host stores, and round robin runs in the order groups became ready. A group blocked on
credit is in no ring until its credit arrives.

A data frame is handed over whole, so a control frame waits behind at most one data frame, the
last feed and what the kernel's socket buffers hold. A 2 MiB append at 40 MB/s is 50 ms,
against `election_min` of 1 s.

The socket keeps its default buffers; `TCP_NOTSENT_LOWAT` is not set. On Linux it also caps
what a write may queue, so a writer to a peer that reads steadily but slowly sees progress
only as the peer's window opens, and its stuck deadline (a write wait of `dead_after` in which
the send queue did not drain) ends the connection (`connection_test`'s `slow_reader` and `busy_reader`). On macOS it bought
nothing measurable in `upload` (a 233 ms gap without it, 195 ms with it).

Queues are bounded: a group queues at most 64 control frames and `data_queue` bytes of data
frames per connection; more are dropped and counted. A lane with frames and no connection dials,
at most once per `redial` (200 ms) after a failed dial; so does Control after a graceful close,
frames or not (Node gone).

**What the budgets count.** The window, the data queue, the receive bound, the send bound and
credit all count a data frame whole, its 25-byte header included, as `put` hands it to the
connection; the connection's own 4-byte length and TLS records are outside every budget, at both
ends alike. The defaults hold the frames they name: `data_frame_bound()`, the largest data frame
a node of default limits sends, is the header and an append of `rpc_bytes` with its codec,
25 + 108 + 32 x 256 (`rpc_entries`) + 2 MiB = 2,105,477 B. `window` is two of them (4,210,954 B)
and `data_queue` four (8,421,908 B), so a group keeps two full appends in flight and four queued.
Sized in payload, the old 4 MiB and 8 MiB held one and three (two frames passed the window by
50 B). `groups_test budgets` checks it as values.

## A lane's links: the group link and its replacements

A lane (a peer node and Control or Bulk) has one link that counts at a time, but during a
rotation more than one runs (rpc-lane.md, Rotation: make-before-break). On the connection's loop
the lane keeps its **group link**, the oldest live link, and its **later links**, oldest first:

- Groups' frames go on the group link and are read from it, as with one link: the rings, credit,
  opens, what the lane owes and the receive bound are the group link's.
- A later link carries the RPC lane's frames only, fed on its own. A group's frame (message, open,
  credit or closed) read on it waits there in order, under that link's own receive bound (`window`
  of data and `arriving` control frames per group, the same refusals past them), and is not
  posted. Each link's bound is its own, since the peer's credit for it is per connection: a group
  may have a full window arriving on each.
- When the group link ends, the oldest later link becomes the group link: a new generation, the
  rings rebuilt from what is queued, credit and opens reset, as a new connection does; then the
  frames that waited on it go through the receive path in order, counted once there against the
  reset bound, and `feed` runs.

Why it is ordered: a sender moves its groups to the next link only when its old link ended, after
both close_notify, and a receiver posts what the next link read only after its old link ended
there, after reading every frame the sender put on it. So a group's frames reach its loop in the
order they were sent, across the switch, and its batches never interleave two connections. A later
link that ends first takes its waiting frames with it, as any ended link's frames go; Raft resends.

A Control link that closes gracefully with a later link up is no node gone: a link is up, so no
`confirm` deadline starts. `consensus_transport_rotate_test groups-sender` and `groups-receiver`
check the order across a rotation at either end, `groups-window` the receive bound with a full
window waiting on each link (control: `arriving-kept`), and `groups_test rotate-held` with the
receiver's reads of the old link held until its replacement is up (control: `groups-follow-new`).

## Node gone: one detector per node pair

A host's Control connection to a peer node is the pair's failure detector: its keepalive (1 s)
and `dead_after` (5 s) already bound how long a silent peer stays connected, whatever the group
count. When the Control link to a node fails or dies, except at `stop()`, every loop hears it through
`on_node_gone(loop, fn)` with the node id, and counts it in `HostTransportStats::gone`. A host
running quiescent groups ([quiescence](quiescence.md), Rest) wires it to
`Driver::leader_gone(node)`, which raises `LeaderGone` at every open group following a leader
there: groups at rest arm no timer, and this report replaces their heartbeats and election
timeouts. A report for a node that comes back costs a pre-vote round, not a leader: the pre-vote
wakes the leader at rest, which heartbeats its followers back.

**A graceful close is no node gone.** A Control link that ends `closed` (both close_notify: a
rotating reload's `rotate`, or the peer's) was closed by a live peer, or by this host. Its lane
redials at once and every `redial` after a failed dial, frames or not, and the node is reported
gone only if no Control link to it is up `dead_after` (5 s) after the close. A link that ends
`failed` or `dead` (a truncated stream, a socket or TLS error, an abort, `stop()` at the peer, a
crash) is reported at once, as before. One deadline per lane (`Lane::confirm_until`, its tick
`Lane::confirm`), on the connection's loop:

| State \ event | Control ends `closed` | ends `failed`/`dead` | a link is up (either dial) | tick, before the deadline | tick at the deadline | `stop()` |
|---|---|---|---|---|---|---|
| linked | confirming: deadline = now + `dead_after`, dial, tick at `redial` | gone reported; idle | - | - | - | stopped |
| confirming | - (no link to end) | - | linked; the deadline cleared | dial unless one is in flight or the spacing holds; tick again | gone reported; idle | stopped: the tick cancelled |
| idle (no link) | - | - | linked | - | - | stopped |

Edges, by the table. A close followed by a partition: the redial hangs (connect, handshake),
and the tick at the deadline reports the node gone whether or not the dial returned, so a
partition costs `dead_after` past the close, as a silent link does. A close during an election:
the candidate's and voters' frames queue on the lane (64 per group) and go on the redialed link;
Raft resends what was dropped, and no report arrives to restart the election. The race between a
report, the redial and the deadline: a link up before the deadline clears it, so the tick that
fires after does nothing; a link up after the report is a node that came back (a pre-vote round,
above); a new link that closes again starts a new deadline; one that fails reports at once. The
deadline has no late rule (deadline.h): a loop that did not run past it reports at its next
turn, as the close itself reported before this rule. A stopping peer aborts its links, so its
peers report it at once; a peer that closes gracefully and then stops is reported at the
deadline. `consensus_transport_graceful_test` checks it:

| Case | What it shows | Mutants it kills |
|---|---|---|
| `rotate` | one quiescent group of voters {1, 2} led on host 2; host 2's rotating reload: no host reports the other gone, and 3 s later host 1's follower keeps its term and leader (a report the mutant makes keeps them too: the follower's pre-vote reaches its live leader, so the gone count is what kills it) | `graceful-gone` |
| `stopped` | the hosts refuse every hello, host 2 closes gracefully, then stops: host 1 reports it gone once, no sooner than `dead_after` (1.5 s here) past the close and within one `redial` and the host's lag after it | `graceful-gone`, `graceful-never-gone` |
| `back` | the hosts refuse hellos for half of `dead_after` past host 2's close, then take them: host 1's Control link is up again and neither host reports the other gone | `graceful-gone` |
| `hang` | host 2 closes gracefully and stops, and a listener that never accepts takes its port: host 1's redial hangs in the TLS handshake, and host 1 still reports host 2 gone once, no sooner than `dead_after` past the close and within one `redial` and the lag after it | `graceful-gone`, `graceful-never-gone`, `dialing-stops-confirm` (no tick while a dial is in flight) |

Both hosts refuse, not one: each end checks its peer's hello, and an acceptor starts its link
before the dialer checks the reply, so a dialer that refuses aborts a link the acceptor already
holds, a `failed` end the acceptor reports at once. With host 2 alone refusing, host 2's own
redials became such links at host 1 whenever host 1 had no dial of its own in flight to win the
tie-break, and host 1 reported host 2 gone at the close (CI, slower hosts). `stopped`, `back`
and `hang` each check that no Control link comes up at host 1 while the hosts refuse.

The detector holds while the Control connection stays up, or is up again within `dead_after` of
a graceful close.

## Tables

Every per-group table is one `GroupTable<V>`: entries dense in a vector (grown by 1.5x), found
through an open-addressed index of `u32` slots (splitmix64, then `(h * n) >> 64` for the position,
so no division; linear probing at load 0.5-0.75; backward-shift deletion; an erase moves the last
entry into the hole).

| Table | Loop | Entry |
|---|---|---|
| `Loop::stored` | the group's | incarnation and serial (24 B) |
| `Opened::groups`, per connection | the group's | the group and the last source it reported (16 B) |
| `Lane::opened` | the connection's | the serial of the open it carries (16 B) |
| `Lane::active` | the connection's | `Active`, while it has something to send or uncredited |
| `Lane::arriving` | the connection's | `Held` (data bytes, frame count), while its group loop has not taken frames read here |
| `Loop::posted`, per connection | the group's | `Held`, while frames posted to the connection's loop are not queued there |

`Lane::owed`, what the host owes the peer, is an `Owing`: a vector of records in arrival order,
not a table (Send, above).

What an idle group holds, field by field: its id (8), incarnation (8) and serial (8); per
connection whose peer opened it, its id and last source on the group loop (16); per connection
that carries its open, its id and serial on the connection's loop (16); and the tables' index
and growth. Its open (80 B: cluster, group identity and epoch, 16 each, and the profile
fingerprint, 32) is the host's, through `open_of`. A serial rises per store on the group's loop
(a group never changes loop). A group in flight holds its `Active` (its two queues' vectors,
freed once empty) until its credit returns.

## What this leaves to later quests

- A frame for a group stored here but closed opens it (X8) once Q4 gives groups a closed
  state.
- A connection closes when no group shares its peer, and its idle cost is measured, in
  transport-idle-cost. Here connections stay up until `stop()`.
- Track C D16's connection-wide window beside the per-group one is not built: the per-group
  windows and the feed bound already bound what one connection queues.

## Checks

`consensus_transport_admission_test` checks the rule and the open's fields as values: each
refusal, an admitted learner and unnamed source, and each field differing in one byte, after an
encode and decode. It checks `Owing` as values too: 200 rounds of a 1,000-record batch with
1,000 repaid hold at most 1,500 records (`owing-keeps-prefix` holds 200,500); 100,000 refusals
of distinct groups owe 4,096 closed answers (`closes-unbounded` owes 100,000); and merged records
keep every byte and the closed (`coalesce-drops-credit`). `consensus_transport_groups_test <fixture> <case>`, each a ctest entry:

| Case | What it shows | Mutants it kills |
|---|---|---|
| `threads` | two hosts of 4 loops, a thread each, exchange 64 groups' frames both ways (run under TSan): each arrives on its group's loop, in order per kind; one Control connection, on the peer's loop at both ends; posts at most one per read per loop | `reader-loop-delivers`, `no-hand-off` |
| `credit` | a group whose loop stalls 1.5 s has at most its window at the receiver; another group's heartbeats keep a 59 ms gap | `no-credit` |
| `reader` | `reader_test`: a group refused for 3 s beside a heartbeat group on the reader's own loop; the heartbeat's longest gap stays near 100 ms | |
| `upload` | four groups upload 2 MiB appends of 1 MiB commands to a reader throttled to 40 MB/s; a heartbeat and a vote on the same connection keep under the 1,000 ms election timeout, or under 1.6 times the 8 MiB window over the reader's delivery rate across the run when the runner slows it (a control frame waits behind at most one window; 216 macos-15-intel probe runs put the gap at 0.34-1.44 of that, the reader at 6-26 MiB/s against 38 nominal); a run delivering under two windows fails | `bulk-ahead-of-control` (the gap becomes the whole 4 s upload) |
| `driver` | three nodes of 2 loops, a Driver per loop with its Sink's `Send` over the transport: two groups elect and commit, the first group's leader restarts, and both commit again on all three; then, quiescent, both groups led from one node rest (nothing moves for 3 s), that node stops, and the node-gone report elects each within its timeout | `node-gone-unreported` |
| `refill` | frames of 40 KiB against a 64 KiB window, so one goes at a time: after the receiver refuses frames for 1 s, and after it restarts with a frame outstanding, a marker frame still arrives | `no-credit-on-refuse`, `no-reset-on-end` |
| `identity` | host 1 sends 20 rounds to host 2, which stores `ok`, four groups each with one open field differing, and one group not yet: none of the mismatched or unstored groups' frames arrive (80 `unopened`), a destination not held and a source on another node are refused (20 `misrouted`, 20 `spoofed`), and an unnamed source is admitted (20); the late group opens once stored; host 1 storing `ok` under another epoch is refused until host 2 stores the same; a forgotten group's frames are refused | `admit-unstored`, `admit-unopened`, `admit-misrouted`, `admit-spoofed`, `open-cluster`, `open-group`, `open-epoch`, `open-profile`, `closed-ignored`, `open-once` |
| `joiner` | `frame_admission`: four nodes of 2 loops; incarnation 4 on node 4 starts with an empty membership, catches up as a learner, is promoted and commits with the others | `voters-only` (the control) |
| `lagging` | `frame_admission`: node 3 is cut off while 4 joins, is promoted and leads by transfer; 3's membership never names 4, and 3 catches up from leader 4 once the cut heals | `voters-only` |
| `scan` | for 100, 1,000 and 10,000 groups on one loop, a control and a data frame each: the groups both hosts' feeds visit stay under 2 per frame sent at each count, and every group's credit returns (`uncredited` back to 0) | `main-feed`: the feed before the rings (consensus:edbb162) with `visited` counted in its scan; `uncredited-kept` |
| `order` | one turn queues data and control frames for three groups; the receiver gets control first, round robin (a0 b0 c0 a1 b1 a2 b2), then data round robin (a0 b0 a1); with a 100-byte window and group a's loop stalled, all of b's frames arrive and exactly one of a's crosses, then a's arrive in order | `ring-at-front`, `bulk-ahead-of-control`, `no-credit` |
| `reconnect` | node 1 over raw Links opens g on host 2 and its frame arrives; after that connection ends, g's frame on the next one without the open is refused (1 `unopened`) and closed back, and arrives once node 1 opens g there | `no-generation-clear`; `no-current` survives (a stale batch never reaches a group loop: see Identity) |
| `backlog` | node 1 over raw Links, through a gate that leaves host 2's bytes unread, opens 6,000 groups on host 2; with the gate held, host 2 sends it 24 MiB and node 1 sends 3 data frames to each group: host 2 owes 18,000 records with its queue full, so they merge per group; once all have arrived the gate opens and each group's credit comes back whole as values, in fewer credit frames than data frames | `coalesce-drops-credit` |
| `owe-order` | as `backlog`, host 2 owes 2,000 groups' credit behind its gated queue, then queues 10 control frames for node 1; once the gate opens node 1 reads every control frame before any credit frame | `owed-before-control` |
| `budgets` | default options; host 2 holds g's loop while node 1 sends g data frames of `data_frame_bound()` (2,105,477 B): two are uncredited at once (`uncredited` = 4,210,954), five more leave four queued and one dropped, and once g's loop runs the six arrive in order with no `overrun` | `payload-budgets` (the defaults sized in payload: the second frame waits) |
| `post-bound` | host 1's bulk loop held; g's sender on its group loop sends 6 data frames of 64 KiB against a 4-frame `data_queue` and 10 control frames against `control_queue` 8: the group loop drops 4, then 2 more, the bulk loop none; once it runs, c0-c7 and d0-d3 arrive in order and the sender takes 4 and 8 more with no drop | `post-unbounded` |
| `receive-bound` | host 2 of 2 loops holds g's loop; node 1 sends g 8 data frames of 16,000 B against a 64 KiB window: the connection ends at the fifth (1 `overrun`) and 4 are delivered; on a new connection 1,000 control frames: 256 delivered, 744 `flooded`, and the next frame arrives on the same connection | `data-unbounded`, `control-unbounded` |
| `install` | three nodes of 2 loops with on-disk journals: node 3 is cut off while 1 and 2 commit and checkpoint; healed, it installs the leader's image (three chunks, as transfer frames on Bulk), validated and activated, and applies an entry past the boundary with its application state equal to the leader's | `no-transfer-out` (consensus-driver-install) |
| `relayout` | three nodes of 2 loops with on-disk journals commit four groups; node 1 restarts with 3 loops, its journal re-partitions, two groups move loop, and all four commit on all three with node 1's frames on each group's new loop | |

A timing case that the host stalled 250 ms or more runs again, at most twice. Each step prints
as it starts, and a case still running after 100 s prints its step, whether each loop still
turns, the loops' counters and every thread's stack (`sample` on macOS, `gdb` elsewhere), then
exits 3. Mutants are
written by `test/transport/mutant_commit.py`; the plain case run at one must fail.

A failed `upload` run on a macOS CI runner also prints each loop's run state and the kernel's
network and page counters. When a connection loop is stuck 250 ms in state U (an uninterruptible
kernel wait), the test runs `sudo -n spindump` on itself for 3 s and prints the threads in `write`,
a socket call or the sampler. Kernel frames print raw as `kernel + 0xN`, N from the loaded kernel's
base, beside the OS build, the kernel's UUID, its base and the KASLR slide: a runner's kernel
exports 18,427 symbols, so any name taken from them is the nearest export, wrong. To name the
frames, download the Kernel Debug Kit for that build (Apple developer login; CI does not download
it), take its release kernel whose UUID matches (`dwarfdump -u`), and run
`atos -o <kernel> -arch x86_64 -l <base> <base + N>`, or look up the unslid `__TEXT` address plus N.
The loop-turn probe the Driver cases share (`LoopLags`: slow-sync, fetch-alongside) does the same
when a loop it alarms on (1,500 ms without turning) is in state U, and prints the report as it
stops.

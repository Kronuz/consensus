# The RPC lane: codec, call table and credit

`include/consensus/transport/rpc.h` holds the request/response lane of the RPC lane design
(consensus:0fd8a7f `docs/design/rpc-lane.md`, revision 2): its frames, one connection's call
table, and the host-wide byte pools that credit draws from. It does no I/O. The host transport
runs one call table per Bulk connection (On Bulk, below); the unit tests run them over pipes.

## Frames

One lane frame is one transport frame: a 24-byte header (`DTRP0001`, kind, flags, two zero
bytes, a 32-bit word, a 64-bit call id), then the kind's fields, then bytes. `decode` rejects a
frame that breaks D3 rules 1-5, and the parts of rule 7 one frame shows, and names the rule in
its `journal::Corruption`:

| Kind | Fields | Length |
|---|---|---|
| 1 `Call` | method, `timeout_ms`, `window`, `total`; inline request | 48-65,584 |
| 2 `Body` | `offset`, `total`; a chunk | 40-65,576 |
| 3 `Credit` | `limit` | 32 |
| 4 `Cancel`, 5 `Error` | code; text | 24-1,048 |
| 6 `Drain` | the highest `Call` id accepted, or 0 | 24 |

`Error` carries 1-6 (`unknown_method`, `overloaded`, `deadline_exceeded`, `cancelled`,
`message_size`, `handler_failed`) or a method's code from 256. `Cancel` carries
`deadline_exceeded`, `cancelled`, `message_size` or `source_failed`, which is 7. A `Body` is
checked as `offset <= total && n <= total - offset`, so `offset + n` never wraps.

## The call table

A `Lane` lives on its connection's loop. The dialer's calls take odd ids and the acceptor's even
ones, so a frame's id tells which end is the caller, and `receive` throws `ProtocolError` for a
frame from the wrong side (rule 6), a `Call` id that does not increase, an id never allocated, a
`Body` off its next byte, past its credit, with a changed total or after its end (rule 7), a
`Credit` that does not increase (rule 8), a second `Drain` or a `Drain` id that is not the
receiver's parity or 0 or was never allocated (rule 10). A frame for a retired id is counted in
`late()` and dropped (rule 9). On a throw the connection closes and calls `close()`. A throw from
this end's own code (the accept callback, a call's `body`, `credit` or `done`) is not the peer's:
it is counted in `failed()` and fails that call alone, `Error handler_failed` from a server and
`Cancel cancelled` from a caller, with the exception's text. A callback may call into the table:
a `close()` from one (a `ready` whose write failed at once, say) runs when the table's outermost
call returns, never while it holds a call (N3). No callback may destroy the table. `send` refuses
bytes past a call's known total at once, before anything changes (N2).

A call ends once at each end, and its `done` runs once: `ok` when the response is consumed to its
end (the caller) or queued to its end (the server); `error` or `cancel` with the frame's code;
`not_processed` when a `Drain` did not cover it or it never queued; `connection_aborted` on
`close()`; `timed_out` when the caller's deadline passed before its `Call` queued. The caller's
deadline sends `Cancel deadline_exceeded`; the server's, arrival plus `timeout_ms` clamped to
`max_call_deadline`, sends `Error deadline_exceeded`. With `LaneOptions::late` set, `expire()`
first gives a call whose deadline passed more than a wheel tick ago that time again, once, capped
at its timeout (T7: `late_extension` in `deadline.h`, the transport's one late-fire rule). A served
call's slot frees when the call ends. The id is allocated when the `Call` is queued, after every wait, so ids reach the peer in
order.

## Credit and pools

`ByteBudget` is a mutex-guarded pool shared by every loop of a host: `rpc_serving_bytes` for
served request bodies, `rpc_calling_bytes` for this host's responses, `rpc_outgoing_bytes` for
queued body bytes. Waits are first in first out, and a wake runs on the releasing thread, which
posts it to the waiting lane's loop.

- A receiver reserves before it grants: the caller's first window in `Call.window`, the server's
  in a `Credit` when it accepts. A server short of one chunk, or at its serving bound, answers
  `Error overloaded`.
- When the consumer has taken half a window, `renew(returned, wanted)` returns the stream's whole
  holding and takes up to a window back in one step, its own bytes first. The holding never
  drops below what the peer may still send, so no other call can strand the stream; it grows
  beyond its own bytes only while nobody waits.
- Every queued frame is charged to `rpc_outgoing_bytes`, header included, until `next()` hands
  it over and its write completes. A `Call` or `Body` waits for the charge, first in first out;
  the small frames (`Credit`, `Cancel`, `Error`, `Drain`) answer the peer and take it at once,
  past the limit if they must (`ByteBudget::charge`), so nobody else takes until they go.
- **A per-connection queue** (A3; Xapiand:a3b4b4903 R2): a table queues at most
  `LaneOptions::queue_bytes` unsent (4 frames, 262,336 bytes), small frames included. A `Call` or
  `Body` that does not fit waits for room, in order, before it asks `rpc_outgoing_bytes`; one
  frame always fits an empty queue. A peer that stops reading therefore holds at most its
  connection's queue, plus the frame being handed over, of the host's pool, and calls to every
  other peer go on.
- **A peer that never reads** (N1, F1): a served response waits for room like any stream, so its
  call keeps its slot and `serving` bounds them. A served call that ends with a small frame
  unsent (its `Error`, from `stop()` or `expire()`, or a `Credit` before the peer's `Cancel`)
  keeps its slot the same way until `next()` takes that frame. A `Call` refused past `serving`
  is answered `Error`, and more than `serving` refusals unsent close the connection
  (`ProtocolError`). A peer's own grants bound its Credits, so a table holds at most a few
  small frames per slot, `serving` + 1 refusals, and a Cancel per call it sent.
- `next()` returns small frames first, in order, then chunks round-robin by call.

## Drain

`drain()` queues `Drain` with the highest `Call` id accepted, ends this end's unqueued calls, and
discards later `Call`s unanswered. The receiver ends its calls above the id, and starts no more.
A call so ended never ran at the peer. Without `on_requeue` it ends `not_processed`, safe to
retry; with it, the table hands it back whole (`Requeued`: its handle, method, options, request
and events, its `done` not run) for the transport to place again (D7). An unqueued call's request
is its one pending chunk, since no credit came before its `Call`; a queued one's is its `Call`'s
chunk, inline or a stream's first, which the table keeps (`retained`) from its `Call` until the
peer's first frame for it or a `Drain` that covers it. No `Body` leaves before the peer's
`Credit`, so a stream above the id sent only that chunk: it is handed back with its `total`, and
its caller's later chunks go on the table it is placed on. A connection's end hands back the
unqueued calls the same way; its queued ones end `connection_aborted`. `drained()` is true once no call is live at the drained end: the connection
writes what `next()` still holds, then closes.

## On Bulk

`HostTransport` (`host_transport.h`) carries the lane on each peer node's Bulk connection, beside
groups' snapshot frames:

- **One call table per Bulk link**, on the connection's loop, made when the link is established:
  the dialer's calls take odd ids, and the version is the one the hellos agreed (`Link::rpc`). A
  link whose hellos share no version ends its waiting calls `protocol_not_supported`; group
  frames are unaffected.
- **Calls.** `call(node, method, options, request, events)` runs on `bulk_loop_of_node(node)`, the
  bulk loop of the node's Bulk link, which carries no group (host-transport.md, Bulk loops). With
  no Bulk link, the call waits and the transport dials Bulk, to any node with an address, so two
  nodes that share no group connect for it; a failed dial is tried again every `redial` until the
  call's deadline (`timed_out`). `sendable`, `write`, `consume`, `total` and `stop` act on a call
  by its `RpcCall`, on the same loop; a call still waiting has nothing sendable. `handle(method,
  serve)` registers a method before `serve()`; the handler gets the `RpcCall` it answers on and
  acts from the call's events.
- **Receive.** A frame starting `DTRP` goes to the link's call table at once, from the
  connection's buffer, on the connection's loop (T5): it never waits on another loop or a shared
  budget. One that breaks a rule, or arrives on Control or with the lane off,
  closes the connection (`malformed`), and its calls end `connection_aborted`.
- **Send.** A feed hands over, in order: the lane's small frames (FIFO), groups' control frames,
  credit owed to groups, then lane chunks and groups' data frames in turn while both wait. Lane
  frames sit outside every group's credit: a group whose window is full holds none of them, and a
  call whose credit is full holds no group frame. A chunk's `rpc_outgoing_bytes` charge returns
  when the connection takes it, and the connection takes a feed only once its queue is out.
- **Deadlines.** One timer per peer, at its earliest deadline: a waiting call's, the call
  table's (`Lane::expire`), or the redial. Both kinds of call deadline take the late-fire rule
  (T7), so a process stop does not end calls that the stop alone made late.
- **Frame bound.** The constructor refuses a `maximum_frame` below the lane's largest frame
  (`rpc::frame_bytes`, a `Call` with a full 64 KiB chunk: 65,584 bytes), beside the `rpc_bytes`
  check.
- **Accounting.** `LaneStats` per loop counts calls, served calls, frames and bytes each way and
  each outcome. Lane frames never move `HostTransportStats`, so a lane-only pair leaves every
  group counter at 0.

- **Fetch is method 1 (D8).** `fetch(node, name, done)` on `bulk_loop_of_node(node)` is a call of
  method 1 whose request is the name, with `fetch_deadline` (30 s); `done` runs on that loop,
  never within the call. With `RpcOptions::reader` set, the host serves method 1: the reader
  gives the name's file, a size and a `read` (fetch.h's `FetchFile`), and the host answers the
  file's bytes under the call's credit with `total` its size, `Error` 256 (`fetch_missing`) for a
  name it holds none of, `handler_failed` when the reader or the read throws or the read's size
  differs, and `message_size` past its `fetch_bytes`, before the file is read. The reply's size
  counts in `rpc_serving_bytes` from before the read until the call ends, so what a peer holds
  open by never granting credit stays within the pool; a reply that does not fit answers
  `overloaded`, unread (`fetch-budget`). The fetcher maps them to bytes, nullopt, `io_error` and,
  for `overloaded`, `resource_unavailable_try_again`; it cancels a reply past
  its own `fetch_bytes` (`message_size`) once the bytes it holds would exceed it: a `Cancel` of
  that call alone, so the connection stays and every other call on it goes on; past `fetches`
  (4) awaiting the node a fetch ends `resource_unavailable_try_again`, as does one a drain refused
  (`not_processed`); `timed_out` and `not_connected` pass through. A fetch is a read, so one whose
  connection ends under it, its Call sent, is asked once more, on a connection that is up, with
  the same deadline and `fetches` slot; when none comes up it ends `connection_aborted` at once
  ([A fetch whose connection ends](#a-fetch-whose-connection-ends)). The oversize refusal so
  costs no other fetch even when the connection ends meanwhile. Its reply
  shares the lane's pools and Bulk's alternation with groups' data frames, so heartbeats on Control
  keep their gaps (`fetch`); the reader and the reply's writes run on the bulk loop, so a reader
  that reads from disk or a send the kernel holds waits there, never on a group loop
  (`fetch-stall`). `Peers` and `DTFT0001` stay until worker-pump-removal deletes them.
- **Holds and lane_idle (T3, D7).** `hold(node)` dials Bulk to `node` and keeps it, sharing a
  group or not, until as many `release(node)`; a failed dial is tried again every `redial`. A
  Bulk connection that has carried no group frame either way, with no hold, no call and nothing
  waiting, drains after `RpcOptions::idle` (60 s). One that carried a group frame stays until
  `stop()`, as Control does.
- **Drain and the graceful close (D4, T8).** Draining sends the lane's `Drain`; once the table is
  drained (no call live at this end), the feed closes the connection gracefully: the frames queued,
  then `close_notify`. A call the peer started past the Drain is placed again on its next
  connection (D7), and a call this host makes on a lane either end drained waits for the next
  connection, so a call racing a close ends `ok`, never `connection_aborted`; a host's own
  `drain()` ends them `not_processed`. A drain whose calls are
  still live at `drain_deadline` (5 s) aborts the connection. `drain()` drains every lane for a
  shutdown before `stop()`: new calls end `not_processed`, and `lanes_drained(loop)` says when the
  loop's lanes are closed. `LaneStats::drains` and `retired` count them.

### A fetch whose connection ends

A connection ends under a fetch in one of these ways; the first row asks it again, and the
second table gives what that ask ends with. A fetch is asked at most twice, and every row ends
within `fetch_deadline`.

| The connection ends | The fetch |
|---|---|
| The peer is silent for `dead_after`, a write is stuck, a socket or TLS failure, the peer's process is gone, a frame breaks a rule, a new Bulk connection replaces it, or a `reload` whose CAs no longer verify the peer's chain | its Call sent: asked again, the second table (`fetches_asked_again` counts it); still waiting for `calling` credit: placed again by the transport (D7, `requeued`), not an ask, so a second ask stays one |
| This host drains past `drain_deadline` | `connection_aborted` at `drain_deadline`; not asked again |
| `remove_node` | `connection_aborted` at once; not asked again unless an `admit_node` follows |
| `stop()` | `connection_aborted` at once; not asked again (a first ask still waiting for its connection ends `not_connected`) |
| The fetcher's oversize refusal | not an end: a `Cancel` of that call alone, `message_size` |
| The second connection ends too | `connection_aborted` at its end |

| The second ask | The fetch |
|---|---|
| A Bulk connection is up, or the redial or the peer's dial brings one up | asked on it, and ends as that call ends: bytes, nullopt, `io_error`, `message_size`, `timed_out`, `resource_unavailable_try_again` (the peer drains), or `connection_aborted` |
| The redial makes no connection: refused, unreachable (within `dial`, 5 s), or the TLS handshake fails, verification included | `connection_aborted` when that dial fails |
| The redial loses the tie-break, or an incoming connection wins | waits for that connection: the first row |
| The redial's hellos fail | `connection_aborted` at the next redial, `redial` (200 ms) later, when it makes no connection |
| The peer refuses this node's boot or wire version | redials every `redial` and ends `timed_out` at `fetch_deadline`: the peer answers, so the connection is not what failed |
| `remove_node`, `drain()` or `stop()` while it waits | `connection_aborted` at once |
| `fetch_deadline` passes while it waits | `timed_out` |

## Rotation: make-before-break

`HostTransport::reload(tls, Reload{.rotate = true, .drain_by, .applied})` moves every link made
under an older context to the new one with no call aborted inside `drain_by` (5 s by default;
Xapiand passes 30 s), and no call placed during the rotation waits on the old link. For each peer
the rotating host drains the old Bulk link's call table and dials its replacement at once; calls
placed from then on go to the replacement once its hellos complete, and the old link keeps the
calls it started until they end or `drain_by`. Groups' frames stay on the old link until it ends,
then move. Nothing on the wire changes: no hello field, no frame, no rule. The peer learns that a
link is being replaced from the `Drain` it already receives. On each loop, after `Links::reload`
(which still aborts the links whose peer no longer verifies) and a rise of `Links::rotation()`,
`rotate` moves each link whose `Link::rotation` is below the loop's:

| Link | What moves it | New calls meanwhile |
|---|---|---|
| Bulk, its lane up | `start_drain` with the rotation's `drain_by` (`rotating`); the table stops counting at once, and the lane dials its replacement | wait in `pending` for the replacement's hellos, then go on it; the old link's started calls go on |
| Bulk, its lane already drained (lane_idle, or the peer's Drain) | its own drain and deadline | as above |
| Control, or Bulk without the lane | a graceful close: its queued frames, then close_notify; the redial at its end (D5) | (no calls) frames queue |
| A link whose handshake began before the rotation | the same, once it is established; a moved Bulk link hands no pending call to its table | as above |

### Decisions

**D1. The peer learns from the Drain; the wire stays.** The rotating end cannot switch alone: the
peer's tie-break keeps a held, undrained link of the lane (host-connection.md, rule 2), so it
refuses a second Bulk connection from the same node. The rotation already sends the old table's
`Drain`, which tells the peer that this link takes no new call either way. That is the signal.
Lost: a hello flag "replaces a link" (a hello change, the owner's), any second hello taking the
slot (wrong for two crossed dials, where the held link is the peer's current one too), and "the
peer's certificate changed" (a rotation whose leaf stays, a trust-only bundle change, sends none).

**D2. A drained link stops counting at both ends.** A Bulk link stops counting at an end once
either end drained its call table: when this end sends `Drain` (`start_drain`: a rotation,
lane_idle or `drain()`), or when it reads the peer's. `Links::supersede` moves it out of the
lane's slot: `find` no longer returns it, the tie-break ignores it, and its connection runs until
it ends. The table moves from the peer's current one to its retired ones, where its started calls
go on. New calls go to the lane's current table, the newest link's that counts; with none, they
wait in `pending`, and the lane dials while calls, a hold or groups' frames wait (the dial rules
below). A closing link (Control, or Bulk without the lane) stops counting at its close, as
before.

**D3. The acceptor waits for the Drain.** The replacement's hello travels a new connection and
can overtake the `Drain`, which waits behind what the old connection has queued: up to its queue
(4 frames) plus the kernel's socket buffers of a stream. So an acceptor holding a counting Bulk
link with the lane (`Link::rpc` nonzero), not lapsed, made before the hello's connection began,
does not refuse that hello at once: it waits, within the hello's deadline (`handshake`, 5 s),
until that link stops counting or ends, and then runs the tie-break. A crossed dial began before
the link it meets was made, so it is refused at once, as before: waiting would let it outlive its
own dialer's loss and make a link the dialer refuses. Lost: refusing at once (the dialer's next try is `redial`,
200 ms, later, added to every call placed in the window: A1 fails), and the peer answering the
Drain with its own (its `Drain` names the highest Call it read, and the rotating end's Calls
queued before the Drain may still be behind it, since `next()` sends small frames first: they
would end `not_processed`). Other hellos that meet such a held link and began after it, a
restarted peer whose old link is not yet dead or one whose boot check passes, wait too, and are
answered once the old link ends or at 5 s: the same answer as before, later.

**D4. Groups' frames switch links at the old link's end, at each end.** A lane's group link is its
oldest live link: every group's frames go on it and are read from it, as today. A link
established while the group link lives (a replacement) carries calls only; a group's frame read
on it waits, under the receive bound (host-transport.md), and is delivered once every older link
of the lane has ended, after all of their frames. When the group link ends, the next link becomes
it: a new generation, the rings rebuilt, credit reset, groups opened again (as a new connection
does today), and the frames that waited are delivered in order. Why it holds: a sender moves its
groups only when its old link ended, after the peer's close_notify, so every frame it sent on the
old link precedes, on that link, what the receiver reads before the old link ends there. This
one rule replaces `Links::wins`' read-out refusal (a hello refused until the draining link read
the peer's close_notify), for both lanes. Lost: moving groups to the replacement at its hellos
(their frames in flight on the old link would be refused as stale, and credit, opens and the
stale-batch rule are per connection: A3's mutant), and new groups on the replacement (both ends
must agree which link a group's frames ride, and nothing on the wire says when a group started).

**D5. Control stays close-then-redial.** Control carries no call, so its close takes one queue-out
and one round trip, bounded by the groups' queues; the redial follows its end, and the peer's
dial is no longer refused while the closer reads out (D4). A make-before-break Control link would
need the peer to learn of the replacement, and Control has no `Drain`: that would be a wire change
(Q2).

**D6. A rotation during a replacement retires the replacement too.** A lane holds one retired link
per rotation still inside its `drain_by`, plus the current one; the group link passes through them
oldest first (D4). Lost: serializing the second rotation behind the first's old link (the link it
moves would take new calls under the older context past the first's `drain_by`, beyond the
stale-link bound cert-ca-replace waits for).

**D7. A drain never fails a call that did not run: the transport places it again.** Two kinds of
call end at a drain without running at the peer. This end's calls not yet on the wire when it
drains (waiting for `calling` credit, `outgoing` bytes or room behind a stream's queued frames),
and calls the peer queued on the old link before it read this end's `Drain`, which this end
discards (lane D4), inline or streamed. Each table hands both back (`Requeued`, [Drain](#drain)), and the transport
places each on the peer's current table, or in `pending` with none, under the same `RpcCall`, so
its caller sees one call that ends once: no consumer asks again, and none sees `not_processed`
for a rotation. A host that drains itself (`drain()`) ends them `not_processed`, and one that
stops, `not_connected`. Lost: leaving them `not_processed` for the caller to retry (Xapiand's
keepalive does not: one `not_processed` clears the leader, membership_node.cc), and a lane-rule
change on the wire (the owner's). The same hand-back serves a call whose connection ends before
its Call queued ([A call at each event](#a-call-at-each-event)).

**D8. A peer's empty Drain hands a call back once.** A host that runs `drain()` drains every link
it accepts at once, so its `Drain` there names no Call (id 0), and a call it handed back would go
on the next link and be handed back again, as fast as links are made, to its deadline. So the
second hand-back of a call by a peer's `Drain` that read none of this end's Calls ends it
`not_processed` (rpc.h:889, 922; host_transport.h:1831): two links at most, a round trip or two
(`rpc_host_test peer-shutdown`). A rotation's own `Drain` on an old link names the Calls the peer
read there; an empty one comes from a replacement the acceptor moves at once (`stream-both`), a
replacement a second rotation drains before reading a Call (D6), or an old link that carried
none. A call meeting two of those in one life ends `not_processed`, its answer before D7.
Hand-backs by this end's drain or a link's end do not count: neither repeats on each link the
peer accepts. Lost: a limit on every peer hand-back (`stream-both`'s crossed old link, then its
moved replacement, would end the call), spacing the re-placements (the call still ends
`timed_out`), and a hello or frame saying the peer shuts down (a wire change, the owner's).

### Lifecycle

One Bulk link with the lane, at one end. "Counts": `Links::find` returns it and new calls may go
on it. Its table is the peer's `current` while it counts and one of its `retired` after.

| State \ event | this end drains (rotate, lane_idle, `drain()`) | the peer's Drain read | its table drained (no live call here) | the lane's group link ends | the link ends (both close_notify) | `drain_by` passes | it fails or dies |
|---|---|---|---|---|---|---|---|
| up (counts) | `Drain` sent; `drains`, `rotated` (a rotation); supersede; table retired; its unqueued calls handed back to `current` or `pending` (D7); a rotation dials at once, any other drain if anything waits | its calls the Drain does not cover handed back (D7), a call's second by a Drain naming no Call ended `not_processed` (D8); supersede; table retired; dial if anything waits | - | it becomes the group link if it is the next (D4) | - | - | its calls end `connection_aborted`; `pending` redials |
| drained (retired, not counting) | (already) | (already) | close gracefully (feed, as today); `retired` | it becomes the group link if next | its table closes (it holds no call); the next link becomes the group link if it was | abort; its live calls `connection_aborted`, `rotate_aborted` (a rotation's) | as up; the next link becomes the group link if it was |
| closing (close_notify sent) | - | - | - | - | as above | as above | as above |

And the lane's links, at one end:

| Lane \ event | rotate | a replacement's hellos complete | the group link ends | a newer link's group frame read |
|---|---|---|---|---|
| one link, up | drain it; dial | (refused, or waits for D3) | no link: today's redial rules | - |
| group link drained, no replacement | (its own deadline) | the replacement is `current`: `pending` goes on it; its group frames wait | no link: redial if anything waits | - |
| group link drained, replacement current | drain the replacement too (D6); dial | a third link is `current` | the replacement becomes the group link: new generation, rings rebuilt, its waiting frames delivered, `feed` | waits for every older link's end |

A lookup: `call` takes the `current` table, or `pending` with none; `sendable`, `write`,
`consume`, `total` and `stop` act on the table the call is on, current or retired; `linked` and
`wire` answer for the group link.

### A call at each event

One call of this end's, by how far it got, against each event that can end it. A call can be
placed again exactly when no byte of it reached the peer's handler: its Call never queued, or the
peer's `Drain` names an id below it. Lines at consensus:e2f9c1c; the sweep at consensus:3ed15e4
found two cells that ended such a call `not_processed` (marked "was NP"), both now handed back.

| Call \ event | this end's Drain (rotate, lane_idle) | the peer's Drain | its link ends (failure, dead, abort) | `drain_by` passes | its deadline |
|---|---|---|---|---|---|
| queued: in `pending`, no table counts | stays; goes on the replacement at its hellos (host_transport.h:1804-1810) | stays (2091-2096) | stays; `ended` redials while it waits (1386-1392, 1407) | (no table) | `timed_out`, after the late rule (2145-2157) |
| unsent: on a table, its Call waits for `calling` credit, `outgoing` bytes or room | handed back, placed on `current` or in `pending` (rpc.h:482, 906-914; host_transport.h:1819-1836) | handed back (rpc.h:892, 906-914); its second by a Drain naming no Call `not_processed` (D8, host_transport.h:1831) | handed back the same way (rpc.h:517; host_transport.h:1969), a fetch's second ask still one (`Placed::again`). Was NP: `not_processed`, re-asked by a fetch alone | none left: the drain handed them back | `timed_out` (rpc.h:470-472, 787) |
| unary sent: an inline Call queued or on the wire, no peer frame yet | stays: its Call is ahead of the `Drain` in the small frames (rpc.h:481, 792), so the peer serves it on the old link | covered: ends on the old link (rpc.h:888-890); above the id: handed back from `retained` (803, 909), its second by a Drain naming no Call `not_processed` (D8) | `connection_aborted` (rpc.h:515): it may have run; a fetch asks again (host_transport.h:1921) | `connection_aborted` by the abort, `rotate_aborted` (2163-2174) | `cancel` `deadline_exceeded` (rpc.h:463-472) |
| streamed sent: a streamed Call queued or on the wire, no `Credit` yet, so only its Call's chunk left | as unary sent | covered: as unary sent; above the id: handed back with its chunk and `total` (rpc.h:802-803, 909). Was NP (F7): `retained` kept only an inline request | as unary sent | as unary sent | as unary sent |
| partly sent: streamed, a `Credit` came, `Body` frames sent | stays on the old link | always covered: the peer granted it before its `Drain` | as unary sent | as unary sent | as unary sent |
| answered: a `Body` or `Error` of the response read | stays on the old link | always covered | as unary sent | as unary sent | as unary sent |

What else ends a call `not_processed`, none of them a call another link could take:

- This host's own `drain()`: calls in `pending` (host_transport.h:722), new calls (1743) and
  handed-back ones (1828). A draining host takes no new link (`open_rpc` drains a new table at
  once, 1812), so nothing could carry them; `rpc_host_test drain-mid-send` shows a call after
  `drain()` ending `not_processed`.
- A call's second hand-back by a peer's `Drain` naming no Call (D8, host_transport.h:1831): that
  peer drains each link it accepts, so no link takes it; `rpc_host_test peer-shutdown`.
- `Lane::call` on a draining table (rpc.h:398): unreachable from the transport, which places a
  call only on a `current` table that is not draining (host_transport.h:1748, 1833); `rpc_test
  drain` shows the table's own answer.

One cell is safe to place again and is not: an unary or streamed Call still in the table's queue,
never taken by `next()`, when its link ends ends `connection_aborted`, as one already written
does; the table does not tell them apart.

### Failure rows

| Case | What happens |
|---|---|
| The replacement's dial fails (refused, unreachable, the peer does not verify the new chain) | as a failed Bulk dial today: calls wait in `pending` and redial every `redial` to their deadlines; the old link's started calls are untouched. A drained table cannot take calls again (lane rule 10), so there is no fallback to the old link |
| The replacement's hello reaches the peer before the `Drain` | the peer's acceptor waits for the Drain (D3), then takes it; past 5 s it refuses and the dialer redials |
| The peer places calls on the old link before it reads the `Drain` | this end discards them; the peer's `Drain` names the highest it read, and the peer places the inline ones above it again on its replacement (D7) |
| This end's calls wait for credit, bytes or room when it drains | handed back at the drain and placed on the replacement once its hellos complete (D7) |
| The peer rotates at the same moment | both drain the old link; each supersedes it, so each acceptor ignores it, and the crossed dials settle by the tie-break (rule 3): one replacement. A replacement whose accept began before the acceptor's own rotation moves at once and is replaced again: at most three links per rotation pair (`stream-both`). Such a moved link takes no part in the tie-break at its acceptor: the acceptor's own crossing dial stays out and links if the peer accepts it, so no end aborts a link the other started (`links_test crossed_rotation`) |
| `drain_by` passes | the old link aborts: its started calls end `connection_aborted`, counted `rotate_aborted`; the next link becomes the group link and its waiting frames are delivered; the peer sees the link fail |
| A group's first frame lands during the switch | it goes on the group link, the old one, while that lives; once the old link closes it waits in the lane's queue and goes on the next. No group's frames are ever on two links at once |
| The old link fails during the switch | as any failed link: its calls end `connection_aborted`, a fetch is asked again; the replacement becomes the group link |
| The replacement ends before the old link | its calls end as any link's; the group frames that waited on it are lost with it (Raft resends, as for any ended link); the lane dials again if anything waits |
| The peer runs a build without this rule | it refuses the replacement while it holds the old link undrained at its end, so the dialer's lost dial redials every `redial` while calls wait, and the replacement comes up once the old link ends: break-before-make, as before |
| The peer runs `drain()` (its shutdown) | it drains each link it accepts at once; a call handed back by two of those `Drain`s, each naming no Call, ends `not_processed` (D8): two links at most, not a dial per round trip to the call's deadline |
| `remove_node` or `stop()` during the switch | every link of the node aborts, current and retired; their calls end as today |

What a dial that made no link redials for (`waiting`), unchanged:

| Dial ended | Calls or a hold wait | Only groups' frames wait |
|---|---|---|
| `failed` (no connection: refused, unreachable, handshake failed) | redial after `redial`, to the calls' deadlines | no redial; the next send or link end dials |
| `lost` (the hellos made no link: the peer refused, or its dial won) | redial after `redial` | redial after `redial` while within `dead_after` plus `redial` of the first lost dial in a row |
| `up`, or the lane takes a link | | the lost run ends |

`remove_node` drops the node's queued Bulk frames, each counted `dropped`. Control carries Raft
messages, which Raft resends; its end reports the node gone on each group loop, and the group's
heartbeats over the redial keep its leader, so no term changes.

### Checks

Each in `rotate_test` or `rpc_test`, one ctest entry per `rotate_test` case; each mutant a commit
on the head (`rpc_mutants.py`), whose plain case must print a FAILED line (`rpc_test` aborts):

| Criterion | Case | What it shows | Mutant |
|---|---|---|---|
| A1 | `held-caller`, `held-server` | 1 KiB echoes from each host to the other every 5 ms, through a 64 MiB streamed echo at full speed outside a rotation, then through a second one held open at 2 MiB across a rotation at its caller (host 1) or its server (host 2), held 1 s, then written at full speed: every echo `ok`, none `not_processed` or `timed_out` at either host, and the p99 of those placed from the rotation to the stream's end within twice the p99 outside it. `calls`: echoes placed during the drain at each end end `ok` while a held call still holds the old link | `queue-behind-drain` (a drained link still counts, so new calls wait for its end) |
| A2 | `held-caller`, `held-server`, `drain-by`, `calls` | the held stream ends `ok` on the old link, byte-equal both ways, `rotate_aborted` and `connection_aborted` 0; past a 300 ms `drain_by` a held call and a held stream end `connection_aborted` at it, `rotate_aborted` 2 | `close-old-at-new` (the replacement's table aborts the retired links) |
| A3 | `groups-sender`, `groups-receiver` | 600 numbered data frames of one group, 16 KiB each, at most two in flight, from host 1 to host 2 across a rotation at the sender or the receiver, a held call keeping the old link up until frame 400: each arrives once and in order, `dropped`, `refused` and `malformed` 0, both links up at once (`groups_test rotate-sender`, `rotate-receiver` and `rotate-held` keep every term through a 64 MiB install) | `groups-follow-new` (a group's frames move to a replacement at its hellos) |
| D7 (F1) | `rpc_test uncalled-requeued` | a drain hands back a call waiting for `calling` credit, for `outgoing` bytes, and for room behind four full `Call`s, each request byte-equal, its `done` not run; the queued calls end `ok` | `uncalled-requeued` (they end `not_processed`) |
| D7 (F2, F7) | `rpc_test raced-requeued`, `peer-calls` | an inline `Call` and a streamed one that crossed the peer's `Drain` are handed back, each with its Call's chunk byte-equal and its `total`; the covered call ends `ok`; over hosts, 16 calls and four 1 MiB streamed echoes racing host 1's `Drain` all end `ok`, the echoes byte-equal, served once each, `requeued` above 0 | `raced-requeued` (the crossing Call ends `not_processed`), `raced-streamed-requeued` (a streamed one does) |
| D7 (link loss) | `rpc_test closed-requeued`, `rpc_host_test fetch-waiting` | a connection's end hands back a call waiting for `calling` credit and one waiting for room, request byte-equal, `done` not run, while queued Calls end `connection_aborted`; over hosts, a fetch waiting for credit when its link ends dead is placed again (`requeued` 1), not asked again, and arrives exact | `closed-requeued` (they end `not_processed`) |
| D8 (C1) | `rpc_host_test peer-shutdown` | host 2's call 300 ms after host 1's `drain()` ends `not_processed` within 1 s (8-9 ms) with at most two links made, `requeued` at most 1, none `timed_out` | `peer-drain-unbounded` (every hand-back placed again: the call ends `timed_out` at its 3 s deadline after about 950 links) |
| A3 (F3) | `groups-window` | one group's full 4 MiB data window waits at host 2's held group loop from the old link while host 1 rotates and sends a second full window on the replacement: 512 frames read, `overrun` 0, then all 521 once and in order | `arriving-kept` (the old link's receive bound carries over) |
| A3 (F8) | `groups_test rotate-held` | node 3's Bulk connections made before its rotate read nothing until its replacement is up and 200 ms more (5-16 ms and 205-223 ms in 10 runs): refused 0, every transfer frame once, no term change | `groups-follow-new` (refused 2-3, a frame lost) |

### Open questions

- **Q2. Control make-before-break?** It needs a peer signal Control lacks (D5). Options: (a) keep
  close-then-redial; (b) a wire signal (the owner's). Recommendation: (a): the measured stall
  (cert-ca-replace D14) is Bulk's; Control's switch costs a round trip and a handshake.

## Evidence

`test/transport/rpc_test.cc` has a case per rule with values, a call's life, the pools under
threads, and two lanes over pipes on two loops (run under TSan). `reenter` closes the table from
`ready` inside `called()`, `stop()` and a served end (ASan; control `close-reenters`), `overrun`
sends past a known total (`send-past-total`), `unread-queue` feeds a table that is never read
until it throws, every unsent byte charged (`refusals-unbounded`), `unread-small` sends a peer
that never reads served `Error`s, cancelled calls' `Credit`s and `expire()`'s `Error`s until it
throws at `2 * serving + 1` Calls, each unsent byte counted (`small-unbounded`), and `queue-cap` streams three
1 MiB requests into a two-frame queue (`rpc-no-queue-cap`). Each of the model's eight
mutants (`test/transport/rpc_mutants.py`) fails the case of its name, and so does `late-deadline`
(T7: a 2.1 s stop past a 10 s deadline gives 2.1 s once, a 30 s one gives 10 s). `fuzz/rpc_fuzz.cc` drives
the decoder and a call table whose pools are below two windows and whose queue is below two frames,
so calls wait for `calling`, `outgoing` and room (N4); its corpus `fuzz/corpus/rpc` (with `seed-past-credit`, a served request's Body past its 4 KiB window, rule 7.6) replays as
`consensus_fuzz_rpc_replay`, and `fuzz/rpc_fuzz.sh` fuzzes it at `-max_len=65600`.

`test/transport/rpc_host_test.cc`, two hosts over loopback TLS, one ctest entry per case:

| Case | What it shows | Control |
|---|---|---|
| `calls` | a 1 MiB streamed echo exact; a 300 ms deadline ends both ends `deadline_exceeded`; a cancel mid-stream ends each end once; every pool back to 0 | |
| `group-full` | a group's receiving loop is held with its 4 MiB credit full on Bulk until 15 calls on the same connection end; none of the group's frames is delivered meanwhile and the largest latency stays under 250 ms plus the host's own lag (the longest a 1 ms sleeper went without running) | `rpc-shared-credit` (lane frames wait for the groups' credit) |
| `call-full` | a call whose server never reads holds its 4 MiB credit and pool; heartbeats on Control keep every gap under 1,000 ms | |
| `lane-only` | no shared group: the call dials Bulk alone, its bytes exact, one link per end, every group counter 0 | |
| `stream` | a 32 MiB request under the lane's credit, heartbeats' gaps under 1,000 ms plus the host's lag (a runner that stops the process stops the heartbeat thread too), the serving pool's and the sender's queued bytes' (`rpc_outgoing_bytes`) high water within one window | `rpc-past-credit` (chunks that ignore the peer's credit) |
| `stalled-peer` | four calls hold 16 MiB of host 2's credit when host 2 stops reading for 4 s; host 1's 2 MiB `rpc_outgoing_bytes` holds at most that connection's queue, so a 1 MiB echo to host 3 completes before host 2 resumes; once it resumes, host 1's send is held 6 s against a 15 s `dead_after` and the four calls end ok | `rpc-no-queue-cap`; control `stalled-peer-default-dead` (the default 5 s `dead_after` ends them `connection_aborted`) |
| `hold` | `hold(2)` on a lane-only pair with a 300 ms lane_idle: Bulk comes up and stays 1 s; `release(2)` drains it about 300 ms later (1 Drain, closed gracefully) | `hold-ignored` |
| `idle-race` | host 1's 300 ms lane_idle drains while host 2's loop is held 600 ms, in which it starts 5 calls on the old connection: all 5 end `not_processed`, none `connection_aborted`, and the next call dials again and completes | `rpc-no-drain` |
| `shutdown` | `drain()` with a 4 MiB echo streaming: it completes whole, a later call ends `not_processed`, the lanes close, no call ends `connection_aborted` | |
| `fetch` | host 2 uploads 4 groups' 1 MiB data frames to host 1 on Bulk while host 1 fetches 16 MiB on the same connection: it arrives exact beside the uploads (one 1 MiB frame per loop turn), heartbeats on Control keep every gap under 1,000 ms plus the host's measured lag, as `group-full` allows (longest 106-258 ms in 96 runs, plain and TSan); a missing name gives nullopt, a throwing reader `io_error`, 48 MiB against a 32 MiB `fetch_bytes` `message_size`, and past 4 awaiting `resource_unavailable_try_again`. Its line counts how links ended (`dead`, `stuck`, `failed`), so a run whose Bulk link ended names the rule that ended it. Then `fetch-dead`: host 2's reader holds node 1's bulk loop 1.5 s against host 1's 1 s `dead_after` with three fetches on the connection (CI's shape: on macos-15-intel a `sendto` held that loop 5.2 s in an uninterruptible kernel wait, run 45453078372), host 1 ends the Bulk link dead, and each fetch is asked again: the 4 MiB ones exact, the 48 MiB one `message_size`. Then a case per row of [A fetch whose connection ends](#a-fetch-whose-connection-ends): `fetch-waiting` (host 1's 1 MiB `calling` pool held by a first fetch whose read holds host 2's bulk loop past `dead_after`, so the second's Call never left when the link ends dead: the first asked again, the second placed again (`requeued` 1), both exact, the second read once; groups_test `fetch-alongside`'s shape on CI run 48049955908), `fetch-partial` (2 MiB of a 48 MiB reply in when its link ends: asked again, exact), `fetch-twice` (`connection_aborted` at the second end, the reader run twice), `fetch-gone` (the peer's process exits in its reader: `connection_aborted` within 1 s of a 4 s deadline), `fetch-unverified` (a `reload` trusting another CA: the redial fails verification, `connection_aborted` within 2.5 s), `fetch-removed` (`remove_node` and `drain()`: `connection_aborted`, not asked again) and `fetch-oversize` (the oversize refusal leaves the connection: links unchanged, none failed). It guards heartbeat stalls, not head-of-line blocking: the Bulk rings serve groups round robin, one frame a turn, so heartbeats sent on Bulk (gaps 150-161 ms) or with `bulk-ahead-of-control` (105-121 ms) pass it | heartbeats withheld 1.5 s (the loop sleeps before its fourth beat); `fetch-not-asked-again` for `fetch-dead`; `closed-requeued` for `fetch-waiting`; consensus:ea48bc8's `host_transport.h` (asks again on any connection) for `fetch-gone`, `fetch-unverified` and `fetch-removed`; `no-clear` for `fetch-partial`; `oversize-aborts` for `fetch-oversize` |
| `fetch-stall` | `fetch`'s first part with host 2's first 16 KB TLS record after the fetch is asked held 3 s inside `SSL_write` (a TLS message callback; macOS's `sosend` sleeps there in its `M_WAIT` cluster allocation, 3.5 s on CI), beside 256 MiB of uploads, bounded as a group's window bounds them (the uploader shares host 2's Control loop, which the stall no longer holds): the stall holds host 2's bulk loop, the fetch arrives exact, and heartbeats on Control keep the same bound | `bulk-on-group-loops` (Bulk on the node's group loop, as before bulk loops) |
| `bulk-loops` | host-transport.md's Bulk loops tables as values. `placement`: each end's Control link on the node's group loop and Bulk link on its bulk loop, dialed and accepted; the fetch reader and the served handler on host 2's bulk loop; host 2 stops with a call outstanding: it ends `connection_aborted` on host 1's bulk loop, and node 2 is gone once on each group loop of host 1, on its own thread, none on the bulk loop. `remove-node`: `remove_node` with a fetch in flight ends it `connection_aborted` at once on the bulk loop, not asked again, and a call after it `not_connected`. `readmitted`: `remove_node` and `admit_node` at the node's pin while the bulk loop is busy, then a call: the bulk loop runs all three before the aborted link's end, and the call completes on a new Bulk link. `requeued`: a Bulk link ends dead (bulk loop held 1.5 s against `dead_after` 1 s) with nine of a group's frames queued; they arrive on the next link, in order. `stop-mid-send` and `drain-mid-send`: a bulk loop held 1.5 s inside `SSL_write`; `stop()` drains every loop once it returns and the peer's fetch ends `connection_aborted`; `drain()` lets the echo in flight complete exact, ends a later call `not_processed`, closes Bulk and keeps Control carrying a group's frame | `accept-by-node` (an accepted Bulk connection stays on the group loop), `remove-control-only` (Bulk and its calls outlive `remove_node`), `remove-table-late` (the call table stays on the aborted link until it ends), `bulk-on-group-loops` |
| `reader` | a group loop of host 2's is held; 10 echoes on node 1's Bulk connection complete, the slowest in under 200 ms (T5) | `lane-via-other-loop` |
| `fetch-budget` | transport-security F2: host 1, a peer that never reads, keeps 256 fetch Calls for a 384 KiB name in flight with a 1-byte window it never opens; host 2, with a 1 MiB serving pool, reads two (its pool's high water within the limit) and answers 254 `overloaded`; host 3's 128 KiB fetch meanwhile arrives exact, and its fetch of an 8 MiB name over a 4 MiB `fetch_bytes` ends `io_error` without a read; once host 1 cancels, every call has ended once and the pool is back to 0 | `fetch-uncharged` (only the queued frames are charged: all 256 replies are read and held) |
| `stop-drain` | host 2 runs in a child process that raises SIGSTOP in its reader; host 1's fetch ends `timed_out`, and after SIGCONT the late reply arrives, is dropped (rule 9) on the same connection, and the next fetch is exact on it (F18) | `forget-is-violation` (never drain), `fetch-deadline-io-error` |
| `local-throw` | a handler acting outside its events and a body consumer that throw each end their call `handler_failed`; the link count, `malformed` 0, a group's frames on Bulk and the next 1 MiB echo show the connection went on | `local-throw-closes` (a local throw closes the connection) |

`test/transport/rotate_test.cc`, a rotation between two hosts, one ctest entry per case
(controls in `rpc_mutants.py`):

| Case | What it shows | Control |
|---|---|---|
| `calls` | a 64 KiB call held across a rotate at host 1 is answered ok, byte-equal; a call placed during the drain at each end waits and is answered ok after it; one after the drain ok; each end established Bulk twice, `rotated` 1; `connection_aborted` 0, `rotate_aborted` 0, `unverified` 0 | `rotate-early-redial` (make-before-break: the held call ends `connection_aborted`), `rotate-by-retire` |
| `peer-calls` | 16 of host 2's calls in flight as host 1 rotates: host 2's ok equal host 1's served, the rest `not_processed`, at least one | |
| `drain-by` | a call held past a 300 ms `drain_by` ends `connection_aborted` 302 ms after the rotate, `rotate_aborted` 1 | `rotate-drain-by-ignored` |
| `handshake` | a Bulk dial held after its TLS handshake across a rotate: its link moves at once, the waiting call is answered ok on the next | `rotate-stale-kept` |
| `control` | 40 control frames queued before a rotate and 20 sent while Control closes arrive once each | `rotate-skips-control` |
| `applied` | `applied` waits for a held loop, runs once on loop 0; a plain reload moves no link | `applied-early` |
| `redial` | one Bulk frame queued to a peer whose handshakes fail: at most 2 dials in 3 s, and `remove_node` drops it; to a peer whose `check_boot` refuses every hello (`dead_after` 1 s): 2 to 10 dials in 2.5 s, none in the next 2.5 s | `redial-after-failed`, `remove-keeps-frames`, `redial-unbounded`, `frames-not-waiting` (a lost dial does not redial for frames: 1 dial) |

`groups_test rotate-sender` and `rotate-receiver` run `install`'s transfer with a 64 MiB image,
a call held on the leader's Bulk link to the follower, and a rotate at either end mid-transfer:
the image activated is byte-equal, every transfer frame sent is delivered once and the transfer
never reaches `snapshot_timeout` (15 s here, past the 5 s a sanitizer build takes for 64 MiB),
`refused` and `malformed` 0 at the receiver, no node's term changes across the rotation (the
terms are read once the receiver holds the leader's term, whatever election ran while it was cut
off), the held call ok (control `rotate-drained-abort`, the drained close by `abort()`).
`rotate-held` holds the receiver's Bulk connections made before its rotate, from the rotate
until its replacement link is established and 200 ms more (at most 2 s, under the 3 s
`snapshot_timeout`), and the leader places a call meanwhile: the transfer's frames in flight on
the old link are unread while both links are up, the call is answered ok on the replacement, and
every frame arrives once on the old link with `refused` 0 (control `groups-follow-new`). Its
line names the connections held, when the replacement came up and when the hold ended.

`group-full`, `call-full`, `stream` and `reader` assert latency bounds a runner that stops the process can break (D100): they carry the ctest label `timing`, which `ctest -LE timing` skips; CI runs them.

`hello_test version` refuses a 32 KiB `maximum_frame` below the lane's 65,584-byte frame
(control `lane-frame-unchecked`).

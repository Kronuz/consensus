# Snapshot channel: a transfer session's lifetime

`SnapshotChannel` (`include/consensus/snapshot_channel.h`) carries install transfers between a
group's Worker and its peers: the sender's Begin, Chunks and Cancel, the receiver's Accepted,
Credits and Result (docs/DRIVER.md, Install). It keeps one channel per peer, each with at most
one trusted session, and at most one incoming and one outgoing transfer. This page states when a
session opens and closes and what clock the receive timeout runs on.

## Sessions

A host registers a session (`register_session`) when its transport has one with the peer: the
Driver does on the peer's first frame, and for its own outgoing transfer's peer before each
step. A session ends with `session_closed`, which the host calls when its transport loses the
peer, and which the channel calls itself:

| Event | The session | The incoming transfer |
|---|---|---|
| `register_session`, no session open | opens | unchanged |
| `register_session`, another session open | the old one closes first | closed with the old session |
| A frame that does not decode, or is bound to another cluster, configuration or session | closes | canceled |
| A Chunk it does not own or out of sequence, a conflicting Begin | closes | canceled |
| A `run_one` tick `timeout` past the transfer's last frame, before its final Chunk | closes | canceled |
| `session_closed` from the host | closes | canceled |
| The Worker closes or fences | every session closes | dropped |
| The Begin that starts the transfer, a Chunk it takes | stays open | marked heard |
| The final Chunk, validation, the Result | stays open | Accepted again at each step of its install; ends with its Result |

A transfer canceled with its session sends no Result; the sender learns of it only from its
own timeout. A frame that arrives after its session closed opens a new one through the host,
and a Chunk on it closes that one too (it owns no transfer). The Begin is the one frame the
channel sends again (below).

## The Begin resend

The host transport may drop a frame (transport/host_transport_send.h), and until the receiver's
Accepted the sender has no frame of its flight in progress to show the loss: a lost Begin, or
its lost Accepted, would cost the whole flight (`snapshot_timeout`). So the sender sends its
Begin again, the same frame under the same key:

| | |
|---|---|
| When | at the first `run_one` tick `resend` (the constructor's: a Driver passes its group's `Timing::rpc_timeout`) after the last Begin was queued, its control slot empty and its session open |
| How often | once each `resend` at most; a tick sees it, so a Driver sends it on its group's next step past that time |
| Until | the flight's Accepted arrives, or the flight ends: its source released (a Cancel follows), its session closed, the Worker closing or fenced |
| Cost | a lost Begin or Accepted costs about one `resend`; a receiver that holds the Begin (Busy, another transfer in progress) holds the repeats behind it, at most `snapshot_timeout / resend` of them per flight |

A repeated Begin is safe because the receiver answers it from the state the first one left,
never reserving twice:

| The receiver holds | A repeat of the same key and descriptor |
|---|---|
| this transfer, in progress | Accepted again on the same reservation (held while its control slot is busy) |
| this transfer, canceling | taken, unanswered; the Result follows the cancel |
| the key's completed Result | the Result again |
| another transfer | held (Busy) until that one ends, then as above |

A repeat with another descriptor closes the session, as any conflicting Begin does. The sender
takes a repeated Accepted as it takes the first while it sends Chunks; after its final Credit
an Accepted counts as install progress (snapshot-progress.md). On an ordered session a repeat's
Accepted arrives before any Credit, since the receiver answers a Begin before the Chunks behind it.

## The receive timeout and its clock

The channel's clock is the last `run_one` tick: `receive` has no tick, so it runs on whatever
that tick was. That clock can be arbitrarily old when a frame arrives: zero on a channel that
never ticked (the Driver creates a learner's channel at its first frame and ticks it after
taking the frame), and as old as the rest on a resting group. A received frame therefore stamps
nothing itself: it marks its transfer heard, and the next `run_one` stamps the transfer's last
activity at its own tick before checking the timeout. The timeout counts from that stamp, so a
transfer ends `timeout` after the last tick that saw a frame of it, never earlier.

The timeout is the group's `Timing::snapshot_timeout` on a Driver (60 s by default). The
leader's flight ends on the same lack of progress (snapshot-progress.md): a flight that fails
(its frames lost, its session closed by a corrupt frame, the peer gone) ends `snapshot_timeout`
after its last progress (a Credit, or past the final Credit a repeated Accepted), released
`TimedOut`, and the leader starts a new flight once its retry delay passes.

`test/snapshot_first_flight_test.cc` runs both at the default flight length on a loop clock an
hour past zero: `first` installs on the first flight, `gone` and `corrupt` end their first flight
at the flight length and install on the second, and `lost` and `unanswered`, whose first Begin or
its Accepted is lost, install on the first flight within four of the group's 40 ms `rpc_timeout`, which a channel
resending at the default 500 ms would miss.
`test/snapshot_begin_repeat_test.cc` checks the receiver's answers to a repeat.

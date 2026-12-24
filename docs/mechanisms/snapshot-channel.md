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
and a Chunk on it closes that one too (it owns no transfer). Nothing in the channel retransmits.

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
at the flight length and install on the second.

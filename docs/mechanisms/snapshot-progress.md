# Snapshot progress: a flight times out on no progress

A snapshot flight ends `TimedOut` after `Timing::snapshot_timeout` without progress, not
`snapshot_timeout` after it started. An image of any size installs on a link that keeps moving
its chunks; a flight that stops moving is still released within one tick of the timeout, and
the leader starts it over as before.

## Sender: the leader's flight

The Core holds one `SnapshotFlight` per peer, stamped `active` when it enters a phase
(`SnapshotNeeded` for `AwaitSource`, `SnapshotSourceReady` for `Sending`). The Worker reports
`SnapshotProgress{peer, key}` for every chunk of the flight's image that moves:

| Event | Phase | What it stamps |
|---|---|---|
| a chunk of the published image verified (`SourceVerify`, sync or async) | AwaitSource | `active = now` |
| a Credit retires a chunk (`Worker::consume_source`) | Sending | `active = now` |
| `SnapshotSourceReady` | AwaitSource to Sending | `active = now` |
| a Tick with `now - active >= snapshot_timeout` | either | releases `TimedOut`, probes |

`now` is the Core's clock, its last Tick: a Credit taken in a Driver turn stamps that turn's
Tick. Progress for another key, or on a node that no longer leads, stamps nothing; the Worker
steps the Core only while `snapshot_active(peer, key)`. `Core::next_deadline` arms
`active + snapshot_timeout`, so a resting Driver group wakes for it.

A Core driven without a Worker never sees `SnapshotProgress`, and its flights keep the length
they had: `snapshot_timeout` from the phase's start.

## Receiver: the channel's reception

`SnapshotChannel` already measures no progress (`snapshot-channel.md`): an accepted Chunk marks
its reception heard, and the next `run_one` stamps `active`; the reception closes `timeout`
after the last stamp, before its final Chunk. The Driver wakes a group for that deadline from
the time its channel last took a frame.

After the final Chunk the leader's flight waits for the Result: validation and activation must
finish within `snapshot_timeout` of the last Credit, not of the flight's start.

## Tests

`test/snapshot_progress_test.cc`, through the Driver with a 2 s `snapshot_timeout` and a
25-chunk image: `steady` moves one chunk per 250 ms, over 3x the timeout, in one flight with
none `TimedOut`; `stalled` drops node 3's Credits after the fourth, and `silent` the leader's
Chunks after the fourth: the flight ends `TimedOut` within one tick of `snapshot_timeout` after
the last Credit, and the second installs.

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
| past the final Credit, a repeated Accepted (`Worker::source_installing`) | Sending | `active = now` |
| `SnapshotSourceReady` | AwaitSource to Sending | `active = now` |
| a Tick with `now - active >= snapshot_timeout` | either | releases `TimedOut`, probes |

`now` is the Core's clock, its last Tick. A Driver turn whose Worker did not tick the Core (an
early return, IO pending with output held) stamps the Tick before it, which shortens that
window by the gap; a leader ticks at least once per heartbeat, so the gap is under one. Progress for another key, or on a node that no longer leads, stamps nothing; the Worker
steps the Core only while `snapshot_active(peer, key)`. `Core::next_deadline` arms
`active + snapshot_timeout`, so a resting Driver group wakes for it.

A Core driven without a Worker never sees `SnapshotProgress`, and its flights keep the length
they had: `snapshot_timeout` from the phase's start.

## Receiver: the channel's reception

`SnapshotChannel` already measures no progress (`snapshot-channel.md`): an accepted Chunk marks
its reception heard, and the next `run_one` stamps `active`; the reception closes `timeout`
after the last stamp, before its final Chunk. The Driver wakes a group for that deadline from
the time its channel last took a frame.

After the final Chunk the reception never times out on the receiver: its install runs to the
Result. Its progress reaches the leader as a repeated Accepted. `Worker::snapshot_position` is
the count of storage steps the install completed, and one function, `Worker::advance_install`,
moves it:

| Event | Position |
|---|---|
| a step done in `prepare_one`: any step on sync storage; the verification's end, the cutover and the bundle's encoding on async | +1 |
| a storage IO completes (`finish_maintenance_io`): each chunk written, each seal, the verification's open, each 64 KiB read back, each bundle chunk, the publication | +1 |
| a step handed to IO, or refused (a cutover not funded, no verification open yet) | unchanged |
| the application's answers, the cutover's record becoming durable | unchanged: each waits between two steps |

The channel takes the position when it takes the final Chunk, and at each `run_one` sends
Accepted when it changed and its control slot is free; a full slot coalesces steps into the
next Accepted. The count is 64 bits and moves by one, so it differs from the last value sent
after any step. The leader takes an Accepted after its final Credit as progress, so its flight
ends `snapshot_timeout` after the install's last step. A wait between two steps is bounded by
`snapshot_timeout`, not the whole install: the application's `ValidateImage` (asked after the
last readback, followed by the cutover) and `ActivateImage` (asked after the publication,
followed by the Result) must each be answered within it. A leader without this rule ignores
the repeats, and a receiver without it sends none: either end keeps the last-Credit bound.

## Tests

`test/snapshot_progress_test.cc`, through the Driver with a 2 s `snapshot_timeout` and a
25-chunk image: `steady` moves one chunk per 250 ms, over 3x the timeout, in one flight with
none `TimedOut`; `stalled` drops node 3's Credits after the fourth, and `silent` the leader's
Chunks after the fourth: the flight ends `TimedOut` within one tick of `snapshot_timeout` after
the last Credit, and the second installs; `silent` also checks that node 3 drops its reception
`snapshot_timeout` after its last Chunk, within a tick. `answering` holds node 3's validation and
activation answers 1.5 s each: the install ends 3 s after the final Credit in one flight.
`step-readback` and `step-storage` slow node 3's storage past its final Chunk on the loop's
clock: each of its 25 reads back by 150 ms, or each of its 6 other storage steps (the seals,
the verification's open, the bundle's, the publication) by 1.2 s. Either install outlasts the timeout, each
step within it, in one flight released `Installed`, at the leader's boundary, term and image
bytes. `snapshot_first_flight_test first` checks node 3 sends one Accepted until its final
Credit and repeats it after.

`test/worker_test.cc --install-position`, a receiver Worker on sync and async storage: its
position moves at each of 64 reads back and at each of the six steps past validation.

`test/worker_test.cc --verify-progress`, a Worker with a 500 ms `snapshot_timeout`: verifying a
64-chunk published source takes over 3x the timeout, a chunk at most 150 ms apart, sync and
async storage, and streams with no flight `TimedOut`.

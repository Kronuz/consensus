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
moves it. The channel takes the position when it takes the final Chunk, and at each `run_one`
sends Accepted when it changed and its control slot is free; a full slot coalesces steps into
the next Accepted. The leader takes an Accepted after its final Credit as progress. The count is
64 bits and moves by one, so it differs from the last value sent after any step.

## Lifecycle past the final Chunk

The install's events, each with whether it moves the position (and so sends an Accepted that
holds the leader's flight open) and what bounds it. The two halves of the design: every step
moves the position, and nothing else does, so a flight ends `snapshot_timeout` after the
install's last step.

| Event | Moves `moved` | Bound | Test |
|---|---|---|---|
| a step done in place (`prepare_one`, `prepare_step` true): any step on sync storage; the verification's end, the cutover and the bundle's encoding on async | +1 | its own time | `worker_test --install-position` (sync, async: exact count) |
| an artifact begun: the BeginApplication and BeginBundle completions | +1 | `snapshot_timeout` (one storage step) | `--install-position` (async) |
| a storage IO completes (`finish_maintenance_io`): each chunk written, each seal, the verification's open, each 64 KiB read back, the bundle's chunk (the tests drive one), the publication | +1 | `snapshot_timeout` each: a seal syncs the whole image | `snapshot_progress_test step-readback`, `step-storage`; `--install-position` |
| a step handed to IO (`prepare_step` false) | no: its completion moves it | the IO's | `--install-position` (async: exact count) |
| a step refused: the cutover not funded (`fund_capture`), no verification open yet | no | a refusal that persists ends the flight `snapshot_timeout` after the last step | `worker_test --retained-regressions` (an incoming cutover refused under quota) |
| `request_install` refused for its Control permit (`Pressure`) | no: not a step; the channel asks again | as a refusal | by construction: it never reaches `advance_install` |
| the wait for `ValidateImage`'s answer (after the verification's end, before the cutover) | no | `snapshot_timeout`; past it the flight ends `TimedOut`, the leader's Cancel disposes the install, the late answer is dropped, the next flight installs | `snapshot_progress_test over-validate` |
| the cutover's durable record (the `io_job_` append, between the cutover and the bundle's encoding) | no | `snapshot_timeout` (journal latency) | argued: the append goes through the Host's completion, not the Driver's storage seam |
| the wait for `ActivateImage`'s answer (after the publication, before the Result) | no | `snapshot_timeout`; past it the flight ends `TimedOut`, the Cancel is `TooLate`, and the install completes | `snapshot_progress_test over-activate` |
| the channel's `run_one` with the position unchanged | no Accepted | | `over-validate`, `over-activate` (a repeat without a step holds the flight open) |
| a fence | no step; the position reads `nullopt` | the next `run_one` closes the reception (`close_fenced`) before the repeat; a fence inside the same `run_one` would send one Accepted, one extra `snapshot_timeout` at most | `worker_test` "a fenced worker's channel closes its sessions" |
| a restart of the receiver | a new checkpoint counts from 0 | its key is new: an Accepted from it matches no flight of the old key | by the key check (`SnapshotKey{term, token, base}`) |
| a term change, a removed peer | none on the leader | the Core clears `peers_`; an Accepted for an ended flight matches no key | by the key check |

Each wait and each storage step is bounded by `snapshot_timeout` on its own, not the whole
install: the application's `ValidateImage` and `ActivateImage` must each be answered within it,
and each storage step (notably a seal, which syncs the image) and the cutover's durable record
must finish within it. One that does not ends every flight `TimedOut` at the same step, so the
leader restarts it; this is still strictly looser than a bound on the whole install. A leader
without this rule ignores the repeats, and a receiver without it sends none: either end keeps
the last-Credit bound.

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
bytes, node 3 sending exactly one Accepted for the Begin and one per install step (36 in all;
the steps: the last chunk's write, the seal, the open, 25 reads back, the verification's end, then the
cutover, the bundle's encoding, begin, chunk and seal, the publication). `over-validate` and `over-activate` hold node 3's validation, or its activation, answer
1.5x the timeout past the final Credit: the flight ends `TimedOut` within a tick of
`snapshot_timeout` after node 3's last Accepted, and node 3 then installs at the leader's
boundary, term and image bytes. `snapshot_first_flight_test first` checks node 3 sends one Accepted until its final
Credit and repeats it after.

`test/worker_test.cc --install-position`, a receiver Worker on sync and async storage: its
position moves by exactly one at each step, none more: 68 through validation (the last chunk's
write, the application's seal, the verification's open, 64 reads back, its end) and 6 past it
(the cutover, the bundle's encoding, begin, chunk and seal, the publication).

`test/worker_test.cc --retained-regressions` mode 13, an incoming install whose cutover the quota
refuses: over 1000 turns, at least 100 of them `Pressure`, its position does not move.

`test/worker_test.cc --verify-progress`, a Worker with a 500 ms `snapshot_timeout`: verifying a
64-chunk published source takes over 3x the timeout, a chunk at most 150 ms apart, sync and
async storage, and streams with no flight `TimedOut`.

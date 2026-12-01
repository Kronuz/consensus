# Pipelined proposals

A driver group at depth N ([`Flow::pipeline`](../DRIVER.md)) keeps up to N proposals accepted and
not yet placed, and persists the staged ones with the leader's next batch. At depth 1 nothing
stages and the group behaves as before. This is the commit rate the depth buys.

## Method

`docs/perf/driver-pipeline.sh` builds `consensus_driver_pipeline_bench` twice from one checkout:
"after" from consensus:2245d5d, "before" from the same tree with `include/` of consensus:deb12f7
(main when the quest started), so both arms run the same bench. The bench runs three nodes on loop
threads over real files (`fdatasync`, `F_FULLFSYNC` on macOS), one group, and 64 callers that each
propose and await the commit in turn, 3 s after a 1 s warm-up. Each row runs before, after, then
after again (`aa`), interleaved, so `aa` against `after` is the run-to-run spread of one arm.

Both runs are exclusive, thermally gated, exit 0, at consensus:2245d5d: macOS 15.8.1 x86_64
(job 261130-214033-04e450) and a Linux 6.8 VM with 4 CPUs on its virtio disk (job
261130-214034-669135).

## Linux (fdatasync)

| Bytes | Depth | Before | After | A/A | Commits per batch (before / after) | p50 ms (before / after) |
|---:|---:|---:|---:|---:|---:|---:|
| 4 KiB | 1 | 452 | 449 | 453 | 0.52 / 0.52 | 140 / 141 |
| 4 KiB | 4 | 433 | 1,508 | 1,587 | 0.50 / 2.00 | 144 / 42 |
| 4 KiB | 16 | 441 | 3,311 | 2,978 | 0.50 / 6.17 | 143 / 19 |
| 64 KiB | 1 | 330 | 329 | 336 | 0.51 / 0.52 | 187 / 187 |
| 64 KiB | 4 | 334 | 505 | 522 | 0.51 / 0.96 | 191 / 110 |
| 64 KiB | 16 | 322 | 509 | 543 | 0.50 / 0.95 | 197 / 119 |

Commits per second. 4 KiB at depth 16 is 7.5x (A/A 6.8x; the two arms differ by 11%); 64 KiB at depth
16 is 1.6x (A/A 1.7x). Depth 1 is unchanged within the spread (2%). At 64 KiB a batch holds
about one command, because a staged batch is capped at one append frame (below), so depth 4
already takes most of the gain and depth 16 adds nothing.

## macOS (F_FULLFSYNC)

| Bytes | Depth | Before | After | A/A | Commits per batch (before / after) | p50 ms (before / after) |
|---:|---:|---:|---:|---:|---:|---:|
| 4 KiB | 1 | 11 | 12 | 12 | 0.52 / 0.53 | 2,614 / 2,504 |
| 4 KiB | 4 | 10 | 30 | 28 | 0.51 / 2.02 | 2,546 / 1,966 |
| 4 KiB | 16 | 10 | 107 | 60 | 0.51 / 7.44 | 2,574 / 599 |
| 64 KiB | 1 | 11 | 10 | 12 | 0.51 / 0.50 | 2,546 / 2,393 |
| 64 KiB | 4 | 13 | 10 | 11 | 0.51 / 0.55 | 2,653 / 2,871 |
| 64 KiB | 16 | 10 | 10 | 10 | 0.50 / 0.91 | 2,554 / 2,567 |

A macOS `F_FULLFSYNC` costs about 50 ms here, so a row is 30 to 100 batches and its commits per
second are noisy: 4 KiB at depth 16 read 107 and 60 on the same arm (59 and 65 in the earlier
run at consensus:f79d32f). The robust figures are the direction (4 KiB is 3x at depth 4 and 6x to 10x at depth 16 over
before's 10 per second, and commits per batch rise from 0.5 to 2 and to 5-7) and that 64 KiB and
depth 1 do not move.

## The byte cap

The first measured head, consensus:f79d32f, regressed 64 KiB at depth 16 on macOS: before 11,
after 6, A/A 6 (job 261130-185455-8b2a7a), with 4 KiB at 59 and 65. Sixteen staged 64 KiB
proposals left as sixteen one-entry appends (64 KiB is the pacing floor), each a follower barrier.
The leader takes one answer per barrier, the last flights outran the 500 ms RPC timeout and were
resent, and each timeout reset the frame to its floor. Raising `rpc_timeout` to 5 s alone took the
arm from 6 to 13-15 per second.

consensus:2245d5d caps the staged batch at one append frame (`Flow::frame_bytes`, else the 64 KiB
floor), so a batch reaches a peer in one append. The 64 KiB rows return to before's rate on macOS (10 per
second, above) and rise 1.6x on Linux; 4 KiB keeps its gain (a per-peer paced-frame cap measured a third lower at 4 KiB
and equal at 64 KiB, so the static cap is the one used). The test is `driver_pipeline_test
frame_cap`; it fails without the cap (job 261130-214051-7d0115).

## Reproduce

```sh
docs/perf/driver-pipeline.sh macos            # from the checkout's root
docs/perf/driver-pipeline.sh linux            # in the Linux gate VM
```

Run each under `quiet exclusive`; a result from a throttled host (exit 124, or `pmset -g therm`
below 100) is rerun, not counted.

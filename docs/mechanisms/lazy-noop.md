# The lazy NoOp and the close over the ballot

A lone voter opened without a closed record elects itself with one journal batch, its ballot,
and appends its term's NoOp only when the group first needs an entry of the term. A group that
is then only read closes into the host's table over that ballot: the table record carries the
closed hard state, and the log forgets the ballot batch. A group created and never written closes
the same way over its founding record when that record is the options' own. Xapiand's design,
section (b) (Xapiand `docs/mechanisms/clean-close.md` at `fb31d5454`; its two gaps at `16cec668f`),
and Detent D176.

## Condition (1): when the NoOp waits

`become_leader` defers the NoOp (`Core::defers_noop`) when the elected node is the lone voter
(`lone_voter()`), its durable commit index is its last index, and a batch holds two entries
(`retained.batch_entries >= 2`). The membership in force is then committed and the log holds every
committed entry, committed, so the commit index already answers a read; and the NoOp rides with
the first write. Otherwise the NoOp is appended at election, as before: several voters; the D4
sequence, where a TimeoutNow target holds an entry its commit lags (`core.h`, `timeout_now` needs
only matched == last); a recovery whose durable commit is below its last index; an uncommitted
configuration in the tail; one entry per batch, where the NoOp could never share a write's batch
and the first write would wait on it forever.

The ballot is persisted before the voter leads, as always. RoleChanged is emitted when the ballot
is durable, with no NoOp batch after it.

## What each event does

`Core::noop_deferred()` is the state: a leader with no entry of its term in its log.

| State | Event | Effect | Test |
|---|---|---|---|
| candidate, ballot durable | elected under (1) | leader, deferred; RoleChanged | `lazy_noop_test election` |
| candidate, ballot durable | elected otherwise | leader; the NoOp in its own batch, RoleChanged once durable | `lazy_noop_test several_voters`, `crash_commit_below_last`; `membership_test` (D4) |
| candidate, ballot durable | elected, (1) but `batch_entries` 1 | leader; the NoOp in its own batch; the first write places at base + 2 | `lazy_noop_test batch_one`, `driver_close_test lazy_batch_one` |
| deferred | Read, local or forwarded | admitted at the commit index, which is the last index (`reads_at_commit`); stays deferred | `lazy_noop_test election`, `learner_read` |
| deferred, with learners | every learner acknowledged the last index and an append carrying the commit index | at rest ([quiescence](quiescence.md)): no heartbeat, no timer; stays deferred | `lazy_noop_test learner_rest` |
| deferred, at rest | Propose | wakes; the NoOp and the command go to every learner, resent while one is behind; rests again once each acknowledged both | `lazy_noop_test learner_behind` |
| deferred, at rest | ChangeMembership adding a learner | wakes; the NoOp first (NotReady), then the change; rests again once every learner, the new one too, acknowledged both | `lazy_noop_test new_learner` |
| deferred | Propose (the staged batch's flush) | the NoOp goes ahead of the first accepted command in the same batch; not deferred | `lazy_noop_test first_write` |
| deferred | ChangeMembership | the NoOp in its own batch; the change answers NotReady (D3(a)) and passes once the NoOp commits | `lazy_noop_test change_membership` |
| deferred | `Driver::change_membership` admitted | AppendNoOp first, once per waiter and term; the change waits while the Core is busy with the NoOp and its commit, then the Core places it | `driver_test rows` (membership) |
| deferred, a change waiting | a higher term before the change reaches the Core | follower; the change reaches the Core, which rejects it NotLeader, as a leader whose NoOp committed at election would | `driver_test lazy_change_lost` |
| deferred | AppendNoOp refused (no room for the NoOp) | still deferred; the change goes to the Core, which answers LogFull | none: a lazy leader is elected with room for its NoOp, and only a write or the NoOp grows its log |
| deferred | AppendNoOp (`Driver::append_noop`) | the NoOp in its own batch, placed like a proposal; a leader at rest wakes, so the NoOp reaches its learners | `lazy_noop_test host_request`, `noop_at_rest`, `driver_close_test lazy_append_noop` |
| not deferred, leader | AppendNoOp | Reject Current | same |
| deferred | a higher term (follower()) | not deferred | `lazy_noop_test several_voters` |
| closed record of a deferred leader | reopen, then Start | leader in the closed term, deferred | `lazy_noop_test reopen`, `driver_close_test lazy_close` |
| closed record naming a leader with no entry of its term, (1) false | reopen | refused as stale: an election follows | `lazy_noop_test reopen`, `batch_one` |

`Driver::change_membership` keeps the contract of an elected NoOp: on a lazy leader the Driver's
admission submits AppendNoOp ahead of the change, and the change waits, unsubmitted, while the
Core persists the NoOp and then its commit index, as any call waits on a busy Core. A lone voter
commits the NoOp with that second batch, so the Core then meets D3(a) and places the change; a
call made right after an election succeeds on its first try. The Core takes no message while
busy, so a higher term reaches it only before the NoOp or after its commit, and the change then
gets the Core's own answer, NotLeader. Each waiter asks once per term: if the Core refused the
NoOp, the change goes on and the Core answers it. `Core::can_change_membership()` still reads
D3(a) as it stands: false on a lazy leader until its NoOp commits.

The NoOp shares the first write's batch, so a lazy leader's first write costs an open group's
two barriers: the batch, and the commit index after it. The NoOp takes a slot in that batch, so the
staged batch's entry cap, the Worker's staged permit, the log caps and the index bound count it;
none of them refuses the first write for it: the batch holds two entries under (1), and the log
caps and index bound refuse a write only where an elected NoOp would have left it no room. The
pipeline's depth and the uncommitted-entries bound do not count it, as an elected NoOp never was.
A Tick's admission plan still reserves ballot, NoOp and commit, for the elections that append it.

A lazy leader with learners rests with no entry of its term (`leader_at_rest`): its commit index
is its last index, which every learner acknowledged with that commit, so it has nothing to send,
and a read needs no learner. Every event that grows its log wakes it first (a write, a
membership change, the host's AppendNoOp), since a leader at rest replicates nothing.

## The close over the ballot

`Worker::close_store` closes a shared group into the host's table when its last record is a
checkpoint covering every batch, as before, or when the batches after the checkpoint hold only
hard state. That second case needs, when retirement begins, the Core able to close
(`closed_state()`: nothing persisting, applied == commit == base), its log at its base
(`last_index() == base_index()`), and no record that changed the log after the checkpoint: the
Worker tracks the sequence of the last founding record or log batch it appended or recovered
(`Recovery::log_sequence`). The close then passes journal's `Store::close(closed, mode)` the durable
hard state as RFTHARD2 (magic, term, vote, commit, the CRC32C of the group's fixed configuration,
CRC32C: 40 bytes), and the journal writes it in the table record's manifest and forgets the ballot
batches. Recovery decodes the record against the options' configuration
(`decode_closed_hard(bytes, configuration)`) and refuses any other ("stored fixed configuration
does not match", the founding record's own refusal). RFTHARD2 replaces RFTHARD1 (36 bytes, no
digest): a record in the older form is corruption. Any log change after the checkpoint
keeps the old rule: the group is released and recovery replays its log.

## A created group closes over its founding record

A group created and never checkpointed has a bare checkpoint record (base sequence 0, no
checkpoint, version 1), its founding record at sequence 1, then its ballots. When the founding
record is the options' own (`Worker::options_record`: a voter's record equal to
`encode_initialization(configuration)`, so no founding roles or limits), the options rebuild
everything it founds, and `closes_over_ballot` accepts that record (`log_sequence_ == 1` over a
bare frontier) as it accepts the ballots: the close writes the durable hard state into the table
record, and the log forgets the founding record and the ballots. The Worker decides on the record
the log holds, never on the options' founding: `options_founded_` is set from the bytes it appends
at sequence 1 and from the bytes recovery replays there (`Driver::recover` hands the Worker no
founding), and is true after a recovery from a closed record. A group with founding roles or
limits (RFTINIT2) keeps the release in every process: a new process recovers with its options,
which do not carry the founding, so only the record knows it. A joiner's join record keeps the
release too.

The closed record stands for the founding record it dropped, so it carries that record's check:
RFTHARD2's digest is the CRC32C of `encode_initialization(configuration)`, which for a closed
created group is the founding record's bytes. A new process whose options name another cluster,
configuration identity, voter set or local voter is refused as the founding record refused it,
in the table, after a reopen restages the record, and after the group closes again. A
checkpointed group's record carries the same digest, and its checkpoint checks the configuration
first. CRC32C detects every change confined to 32 bits and misses a wider one with probability
2^-32: the check catches a misconfigured process, not a forged record.

Recovery meets the record as a bare frontier at sequence S > 0 with a closed hard state; the
journal calls no restore for it, and replays the batches after S. The Worker holds those batches
until the frontier names the record, then replays the options' founding record at 1
(`encode_initialization(configuration)`, whatever founding the Worker was handed), supersedes
through S with the record's hard state (`Recovery::supersede`, which also checks that its commit
index is 0, the log being empty), and replays the held batches after it, so they are checked
against the record's hard state as batches after a bundle are. The held batches are a copy of the
records the journal holds for the replay, at most the group's live log. A bare frontier with a
closed hard state under another configuration (a joiner's included), at S = 0, or after a replayed
founding record is corruption.

## Close modes

`Driver::close(id, mode)` passes `mode` to `Store::close` when the Worker closes its Store
(`Worker::close_mode`, read by `close_store`). `Close::now`, the default, commits the table record
before the close completes; `Close::deferred` stages it on the host, the group open in the table,
until `Host::commit_closes()` commits every staged record at once (journal's
`docs/mechanisms/clean-close.md`, Staged closes, for the staged window's rules: a reopen
withdraws the record, a park skips the group). The mode applies only to a close into the table: a
released group has no record. Closes joined on one group take `Close::now` if any of them asks for
it; the Driver sets the mode each time a close joins, so it is in force before the Worker's
retirement reaches `close_store`. A close that joins after `close_store` ran (while the Driver
still waits on the group's IO or a watch) takes the mode the Store closed with: the host commits
staged records only all at once (`commit_closes`). `leave` closes now.

## Recovery takes the later hard state

The closed hard state rides in the manifest, so it reaches recovery from the table and from the
record a reopen restages as the group's first log record (journal's `recover_shared`). The
Worker's restore callback merges it after the bundle (`Recovery::supersede`): the higher term, at
equal terms the record's vote (a different vote in the same term is corruption), the higher
commit index, and the next batch at the record's sequence. A later checkpoint carries the field on
harmlessly: its bundle's hard state is at least as late.

| Crash point | What an open finds |
|---|---|
| Before the close, group only read | the checkpoint and the ballot batch T: hard state T, commit == last, a lazy election to T + 1 |
| After the table record | closed, hard state T in the record: the same process resumes T (its closed state), a new one elects T + 1 |
| After a reopen from the table, before the next ballot | the restaged record holds T: elects T + 1 |
| After a lazy leader's first batch, before its commit | commit < last: the NoOp at election, which commits the entry |
| A created group only read, before its close | the bare checkpoint record, the founding record, the ballot T: replays them, elects T + 1 |
| A created group, after the table record | closed, bare, hard state T: the options' founding record, then T; the same process resumes T, a new one elects T + 1 |
| A created group, after a reopen from the table and its next ballot T + 1 | the restaged bare record (T), then the ballot: T + 1, elects T + 2 |
| A created group reopened, after its first write | the restaged bare record, then the write's batch: the entries recover over T |
| A created group with founding roles or limits, closed in any process | released: the founding record and the ballots stay in the log; recovery replays them |
| A closed created group, a new process with another fixed configuration | refused: the record's digest does not match (Corruption), nothing elected |
| A deferred close, before `commit_closes` | the table holds the group open and its log is not forgotten: as before the close |

## Tests and mutants

`test/lazy_noop_test.cc` covers the Core rows and `Recovery::supersede`; `test/driver_close_test.cc`
(`lazy_close`, `lazy_kill_after_reopen`, `lazy_created_close`, `lazy_created_reopen`,
`lazy_created_reopens`, `lazy_created_founding`, `lazy_created_founding_recovered`,
`lazy_created_killed`, `lazy_created_configuration`, `close_modes`, `lazy_append_noop`, `lazy_batch_one`)
covers the close and recovery through the Driver over faultfs; `test/membership_test.cc` the D4
handoff. The
seeded faults in `test/driver_mutants.py`: `lazy-any-commit` (drops commit == last; the D4 target
defers), `lazy-ignores-batch` (defers at one entry per batch; the first write never places), `closed-bundle-only` (keeps the bundle's term; a new process re-elects T),
`closed-table-only` (merges only from the table; recovery after a reopen and a kill re-elects T),
`supersede-drops-vote` (an equal-term record's vote is lost where the bundle has none),
`ballot-close-ignores-log` (a created group with founding limits forgets its founding record),
`ballot-close-ignores-founding` (the same, through the options' founding test alone),
`closed-founding-ignored` (recovery over a created group's closed record keeps hard state 0; a new
process re-elects T), `founding-from-options` (a recovered group's founding judged by the options;
a group founded with limits closes and loses them), `founding-ignores-log` (the replayed founding
record not read; a created group recovered before its close is released),
`closed-configuration-unchecked` (the closed record's digest not compared; another configuration
recovers), `close-drops-mode` (a deferred close commits at once), `close-last-mode`
(joined closes take the last one's mode), `change-skips-noop`, `change-skips-lazy-noop`
(driver_test `rows`, `lazy_change_lost`: the Driver submits the change without the NoOp, which
the Core rejects NotReady),
`lazy-refuses-reads`, `lazy-index-ignores-noop` (consensus_test: a proposal near index exhaustion
must leave room for the NoOp ahead of it), `staged-counts-noop` (driver_pipeline_test: the NoOp
is no proposal in the pipeline's depth), and `pack-pre-clean-close-bound` (worker_test
`--continuation-pack`).

# The lazy NoOp and the close over the ballot

A lone voter opened without a closed record elects itself with one journal batch, its ballot,
and appends its term's NoOp only when the group first needs an entry of the term. A group that
is then only read closes into the host's table over that ballot: the table record carries the
closed hard state, and the log forgets the ballot batch. Xapiand's design, section (b)
(Xapiand `docs/mechanisms/clean-close.md` at `fb31d5454`), and Detent D176.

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
| deferred | Propose (the staged batch's flush) | the NoOp goes ahead of the first accepted command in the same batch; not deferred | `lazy_noop_test first_write` |
| deferred | ChangeMembership | the NoOp in its own batch; the change answers NotReady (D3(a)) and passes once the NoOp commits | `lazy_noop_test change_membership` |
| deferred | AppendNoOp (`Driver::append_noop`) | the NoOp in its own batch, placed like a proposal | `lazy_noop_test host_request`, `driver_close_test lazy_append_noop` |
| not deferred, leader | AppendNoOp | Reject Current | same |
| deferred | a higher term (follower()) | not deferred | `lazy_noop_test several_voters` |
| closed record of a deferred leader | reopen, then Start | leader in the closed term, deferred | `lazy_noop_test reopen`, `driver_close_test lazy_close` |
| closed record naming a leader with no entry of its term, (1) false | reopen | refused as stale: an election follows | `lazy_noop_test reopen`, `batch_one` |

A change is a host's call: `Driver::change_membership` on a lazy leader rejects `NotReady` once,
with the NoOp appended, and passes on the retry; a host that changes membership right after an
election asks for the NoOp first (`append_noop`, then `committed`). `Core::can_change_membership()`
stays false on a lazy leader until its NoOp commits, as D3(a) reads.

The NoOp shares the first write's batch, so a lazy leader's first write costs an open group's
two barriers: the batch, and the commit index after it. The NoOp takes a slot in that batch, so the
staged batch's entry cap, the Worker's staged permit, the log caps and the index bound count it;
none of them refuses the first write for it: the batch holds two entries under (1), and the log
caps and index bound refuse a write only where an elected NoOp would have left it no room. The
pipeline's depth and the uncommitted-entries bound do not count it, as an elected NoOp never was. `leader_at_rest` needs an entry of the term, so a lazy leader with
learners rests only after its first write. A Tick's admission plan still reserves ballot, NoOp and
commit, for the elections that append it.

## The close over the ballot

`Worker::close_store` closes a shared group into the host's table when its last record is a
checkpoint covering every batch, as before, or when the batches after the checkpoint hold only
hard state. That second case needs, when retirement begins, the Core able to close
(`closed_state()`: nothing persisting, applied == commit == base), its log at its base
(`last_index() == base_index()`), and no record that changed the log after the checkpoint: the
Worker tracks the sequence of the last founding record or log batch it appended or recovered
(`Recovery::log_sequence`). The close then passes journal's `Store::close(closed)` the durable hard
state as RFTHARD1 (magic, term, vote, commit, CRC32C: 36 bytes), and the journal writes it in the
table record's manifest and forgets the ballot batches. Any log change after the checkpoint keeps
the old rule: the group is released and recovery replays its log. A created group never
checkpointed has its founding record after its (empty) checkpoint record, so it is released.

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

## Tests and mutants

`test/lazy_noop_test.cc` covers the Core rows and `Recovery::supersede`; `test/driver_close_test.cc`
(`lazy_close`, `lazy_kill_after_reopen`, `lazy_created_close`, `lazy_append_noop`, `lazy_batch_one`) covers the
close and recovery through the Driver over faultfs; `test/membership_test.cc` the D4 handoff. The
seeded faults in `test/driver_mutants.py`: `lazy-any-commit` (drops commit == last; the D4 target
defers), `lazy-ignores-batch` (defers at one entry per batch; the first write never places), `closed-bundle-only` (keeps the bundle's term; a new process re-elects T),
`closed-table-only` (merges only from the table; recovery after a reopen and a kill re-elects T),
`supersede-drops-vote` (an equal-term record's vote is lost where the bundle has none),
`ballot-close-ignores-log` (a created group forgets its founding record), `change-skips-noop`,
`lazy-refuses-reads`, `lazy-index-ignores-noop` (consensus_test: a proposal near index exhaustion
must leave room for the NoOp ahead of it), `staged-counts-noop` (driver_pipeline_test: the NoOp
is no proposal in the pipeline's depth), and `pack-pre-clean-close-bound` (worker_test
`--continuation-pack`).

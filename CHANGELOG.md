# Changelog

Notable changes to `consensus`, newest first. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/); the library has no releases, so
entries are dated.

Upgrading a pin from before 2026-10-30: [the consumer upgrade note](https://github.com/Kronuz/cpp-libraries/blob/main/docs/UPGRADING-2026-10.md#consensus) lists what changes for callers, how to find affected inputs, the commits not to pin, and the speedup.

## 2026-12-26

### Fixed

- A lazy lone voter with learners rests ([quiescence](docs/mechanisms/quiescence.md)) once every learner acknowledged its last index and an append carrying its commit index, with no entry of its term: a read-only group with learners no longer heartbeats them forever (`lazy_noop_test learner_rest`). The host's `AppendNoOp` wakes a leader at rest, so the NoOp reaches its learners (`noop_at_rest`); a write and a membership change already woke it (`learner_behind`, `new_learner`) ([docs/mechanisms/lazy-noop.md](docs/mechanisms/lazy-noop.md)).

## 2026-12-23

### Added

- `SnapshotProgress{peer, key}`, a Worker-internal `Event`: the Worker reports each chunk of a flight's image it verifies or the peer credits ([docs/mechanisms/snapshot-progress.md](docs/mechanisms/snapshot-progress.md)). A host submitting it gets `std::invalid_argument`, as for `SnapshotSourceReady`.

- `Driver::GroupState::receiving`: the group holds an incoming image. `Worker::snapshot_position`, the storage steps an incoming install completed, and `Worker::source_installing`, the peer's report that it moved ([docs/mechanisms/snapshot-progress.md](docs/mechanisms/snapshot-progress.md)).

### Fixed

- Past the final Credit a snapshot flight ends `TimedOut` `snapshot_timeout` after the receiver's install last moved, not after the final Credit: the receiver repeats Accepted at each storage step of its install (each chunk written, each 64 KiB read back, each seal, the bundle's chunk, the publication), so an install whose steps together outlast the timeout installs in one flight (`snapshot_progress_test step-readback`, `step-storage`; `worker_test --install-position`, sync and async storage); `ValidateImage` and `ActivateImage` are each answered within `snapshot_timeout` (`answering`), and each storage step and the cutover's durable record finish within it; nothing else moves the install, so a wait or a refused step that outlasts the timeout ends the flight `TimedOut` `snapshot_timeout` after the last step (`over-validate`, `over-activate`; `worker_test --retained-regressions`, a refused cutover). A source whose verification outlasts the timeout streams in its first flight (`worker_test --verify-progress`, sync and async storage).
- A snapshot flight ends `TimedOut` `Timing::snapshot_timeout` after its last progress, not after its start: an image whose transfer takes longer than the timeout at the link's rate (750 MB at 100 Mbit/s under the 60 s default) restarted forever and never installed. A stalled flight is still released within one tick of the timeout (`snapshot_progress_test` `steady`, `stalled`, `silent`). A Core driven without a Worker keeps the flight length it had.

## 2026-12-22

### Added

- Founding, `include/consensus/transport/founding.h`: a cluster of one made where no member exists to join through. `fresh_identity()` (16 random bytes, never the zero id), `identity_hex(id)`, `node_prefix(cluster, application)` (`spiffe://<32 hex digits>/<application>/node/`, the `Issuer`'s and `ClusterCa`'s prefix), `found_ca(cluster, common_name, valid)` (a self-signed P-256 CA named `<common_name> <cluster hex>`, backdated min(1 h, `valid` / 12)), `found_node(ca, ca_key, prefix, node, names, until)` (node `node`'s fresh key and the leaf the `Issuer` would sign, valid to `until`; given `not_after(ca)` it ends with its CA), `not_after(certificate)`, `certificate_pem`, `key_pem`. Xapiand's `make_ca` and the `Issuer`'s node 1 leaf match `found_ca` and `found_node` field for field ([docs/mechanisms/founding.md](docs/mechanisms/founding.md); `consensus_transport_founding`; mutants `alt-names-uri-only`, `founded-leaf-a-year`).
- `IdentityFile` and `publish(io, files)` are public in `kronuz::consensus::transport`: each file written crash-whole through an IO bound to its directory, as `Joined::save` writes. `join_detail::IdentityFile` and `join_detail::publish` name the same type and function.
- `Issuer` takes an optional `SubjectAltNames{dns, ip}` after `retry`: its leaves name those DNS names and IP addresses after their URI, in order; without them the subjectAltName extension is byte for byte the URI-only one it made.

### Fixed

- `publish` refuses an empty list (it crashed on `files.front()`), a null, empty, `.`, `..` or slash-bearing name, and a name given twice by `std::system_error` (EINVAL) before it writes anything, as its contract says; a bad name had thrown `std::invalid_argument` from the IO after earlier files were staged (`founding_test`; mutant `publish-unchecked`).

### Changed

- Every name signed into a certificate is checked before signing, and a malformed one throws `std::invalid_argument` from `found_ca`, `found_node` and the `Issuer`'s constructor: a DNS name is a host name in RFC 1123's preferred syntax (labels of 1-63 letters, digits and `-`, none starting or ending with `-`, no empty label or final dot, 253 characters in all), an IP address one `a2i_IPADDRESS` reads, the node prefix printable ASCII with no space (the `Issuer` refused only an empty one), and `found_ca`'s common name 1-31 printable ASCII characters ([docs/mechanisms/founding.md](docs/mechanisms/founding.md), Names; `founding_test`; mutants `dns-characters-only`, `prefix-any-text`, `ca-name-unchecked`).

## 2026-12-17

### Changed

- `Issuer` takes `valid` and `retry` as `std::chrono::seconds` (callers passing hours or minutes compile unchanged) and backdates a certificate's notBefore by min(1 h, `valid` / 12), the clock skew a renewal tolerates, so a certificate of seconds is born before its renewal point (`admission_nodes_test short`; mutant `backdate-300`).

## 2026-12-09

### Changed

- `Peers` pins voters by key: each `PeerOptions::pins` entry is the voter's `key_pin` (the SHA-256 of its certificate's DER SubjectPublicKeyInfo), as `NodePins` pins. `validate_peer_identity` and `authenticated_voter` compare `key_pin`, so a voter's renewed certificate for the same key keeps its identity and a CA-signed certificate for another key is refused. `certificate_fingerprint` is removed: callers compute pins with `key_pin(X509 *)` or `key_pin(EVP_PKEY *)` ([docs/mechanisms/admission.md](docs/mechanisms/admission.md), Keys, renewal and reload; `consensus_transport_authentication`; `test/transport/tls_mutants.py`).

## 2026-12-08

### Changed

- `HostTransportOptions::window` and `data_queue` default to two and four of the largest data frame a node of default limits sends, `data_frame_bound()` (the 25-byte header and an append of `rpc_bytes` with its codec, 2,105,477 B): 4,210,954 and 8,421,908 B. Every budget counts a frame whole, header included, so the old 4 MiB and 8 MiB held one and three such frames ([docs/mechanisms/host-transport.md](docs/mechanisms/host-transport.md), What the budgets count; `groups_test budgets`; mutant `payload-budgets`).
- `FetchReader` returns a `FetchFile` (a size and a `read`) instead of the bytes; `in_memory(bytes)` makes one. A file over `fetch_bytes` is refused before it is read, by `HostTransport` and `Peers` alike. `HostTransport` counts a served reply's size in `rpc_serving_bytes` from before the read until the call ends and answers `overloaded` when it does not fit, so a peer that never grants credit holds at most the pool; the fetching host reports `overloaded` as `resource_unavailable_try_again` ([docs/mechanisms/rpc-lane.md](docs/mechanisms/rpc-lane.md); `rpc_host_test fetch-budget`; mutant `fetch-uncharged`).

### Fixed

- A fetch whose connection ends while its Call still waits on the lane for `calling` credit is asked again on the next connection, as one whose Call left is; it ended `not_processed`, reported as `resource_unavailable_try_again`, so a Bulk link that ended dead failed the fetch queued behind another ([docs/mechanisms/rpc-lane.md](docs/mechanisms/rpc-lane.md), A fetch whose connection ends; `rpc_host_test fetch-waiting`; mutant `fetch-waiting-not-asked-again`).
- A group loop's frames posted to a connection on another loop are bounded per connection and group by the connection's own queue rule (`data_queue` bytes, `control_queue` frames) until that loop queues them; past it `send` drops and counts them. A bulk loop held in the kernel no longer lets an open-loop sender pile memory into its post queue ([docs/mechanisms/host-transport.md](docs/mechanisms/host-transport.md), The send bound; `groups_test post-bound`; mutant `post-unbounded`).

### Added

- `bulk_loops_stress_test`: calls, fetches and numbered group frames on every loop beside remove/admit churn, then `stop()`; every call and fetch ends once and frames arrive in order (run under TSan in CI).
- The rpc fuzzer's op 5 toggles whether the peer reads, so a peer that does not read is fuzzed.

## 2026-12-07

### Added

- Read leases, with `Timing::lease_drift` (the clock drift bound in parts per million; 0, the default, changes nothing): `Core::lease_until(applied)` and `Worker::lease_until` answer until when a member may serve reads from its state at `applied`, ending before any leader of a later term can be elected for clocks within the bound. The leader's lease is linearizable and anchors at the appends a quorum answered while `reads_at_commit()` held; a follower's is bounded-stale (it holds every write acknowledged (E - d) / (1 + rho) before it ends) and comes from a grant each AppendRequest carries, anchored at the follower's own answer. With a lease a vote guard refuses pre-votes and untransferred votes while leading and for `election_min` after a leader's frame, Start or leaving leadership (Gone and LeaderGone keep it), a lone voter's own election waits for it, a transfer voids the lease, its TimeoutNow waits `E - d` past the newest anchor granted with, and an abort after one steps the leader down. `Receive::at` stamps a frame's receipt; with a lease the Core steps it at `max(now, at)` and a Tick earlier than the Core's clock drives it at that clock instead of being dropped (without one `at` is ignored); a Worker steps follower appends it held at their newest receipt; `PeerOptions::clock` stamps frames at the reader. The clock must count suspend (`CLOCK_BOOTTIME` on Linux, `CLOCK_MONOTONIC_RAW` on macOS, `CLOCK_MONOTONIC` on FreeBSD); the Driver's Scheduler clock does not, so `Driver::open` throws for a group with `lease_drift`. Wire: AppendRequest carries the leader's start and the grant (32 bytes), AppendResponse the answered start (8 bytes); no message is added ([docs/mechanisms/read-lease.md](docs/mechanisms/read-lease.md); `read_lease_test`, `simulation_test`'s lease seeds; `test/read_lease_mutants.py`).
- `Driver::GroupState::committed_membership` and `Worker::committed_membership()`: the membership in force at the commit index (the newest Configuration entry at or below it, else the base's), beside the latest one, `GroupState::membership` and `Worker::membership()`, whose name and meaning stay (the newest entry, committed or not, which a new leader can still truncate). The committed one moves only with the commit index: unchanged by an append and by a conflicting leader's truncation, the appended entry's once its index commits (at once on a lone voter, after a lazy leader's NoOp), the image's or newer after a snapshot install, and the one at the durable commit index after a restart ([docs/DRIVER.md](docs/DRIVER.md), Membership in GroupState). Xapiand's cluster answers a group's `members` from it. No wire or format change (`driver_test committed_membership`, `committed_membership_lone`; `worker_test --committed-membership`; `simulation_test`'s committed-membership invariant; mutants `committed-membership-latest`, `core-committed-membership-latest`).

### Fixed

- A snapshot install that retains no log suffix and names no membership (the fixed voters) now resets the node's base membership to the fixed voters; it kept the node's old base, so `committed_membership()` and `membership()` showed a stale roster until a reopen

### Changed

- `Driver::change_membership` on a lazy leader succeeds on its first call, as it did when every election appended its NoOp ([docs/mechanisms/lazy-noop.md](docs/mechanisms/lazy-noop.md)). The Driver's admission asks the Core for the term's NoOp ahead of the change, and the change waits while the Core persists the NoOp and its commit, then the Core places it; before, the call appended the NoOp and failed with `rejected{NotReady}`, passing on a retry. A higher term that ends the leadership before the NoOp gets the Core's answer, `rejected{NotLeader}`, as a leader whose NoOp committed at election gets. `Core`'s `ChangeMembership` and `can_change_membership()` are unchanged (`driver_test rows`, `lazy_change_lost`; mutant `change-skips-lazy-noop`).

## 2026-12-06

### Changed

- `Driver::close(id, mode)` takes journal's close mode (`consensus::Close`, an alias of `kronuz::journal::Close`) and passes it to the Store's close ([docs/mechanisms/lazy-noop.md](docs/mechanisms/lazy-noop.md), Close modes; Xapiand's clean close (b) item 1). `Close::now`, the default, commits the table record before the close completes, as before; `Close::deferred` stages it on the host until `Host::commit_closes()`. Closes joined on one group take `Close::now` if any asks for it (`driver_close_test close_modes`, over a created and a checkpointed group; mutants `close-drops-mode`, `close-last-mode`).
- A group created and never written closes into the host's table when its founding record is the options' own (no founding roles or limits): the record carries the durable hard state and the log forgets the founding record and the ballots; before, the group was released and each new-process open added a ballot batch to its log. Recovery from that record rebuilds the founding record from the options and takes the record's hard state, so a new process elects the term after the ballot's; the batches after a reopen replay over it. A group with founding roles or limits is still released ([docs/mechanisms/lazy-noop.md](docs/mechanisms/lazy-noop.md), A created group closes over its founding record; Xapiand's clean close (b) item 2; `driver_close_test` `lazy_created_close`, `lazy_created_reopen`, `lazy_created_reopens`, `lazy_created_founding`; mutants `closed-founding-ignored`, `ballot-close-ignores-founding`, `ballot-close-ignores-log`).
- The closed hard state is RFTHARD2 (40 bytes): RFTHARD1's term, vote and commit, and the CRC32C of the group's fixed configuration (`encode_initialization`). `encode_closed_hard(hard, configuration)` and `decode_closed_hard(bytes, configuration)` take the configuration, and recovery refuses a record closed under another ("stored fixed configuration does not match"), so a closed created group, whose founding record the close dropped, still refuses a process with another cluster, configuration identity, voter set or local voter, in the table, after a reopen and after it closes again. A record in RFTHARD1 is corruption ([docs/mechanisms/lazy-noop.md](docs/mechanisms/lazy-noop.md), A created group closes over its founding record; `lazy_noop_test closed_hard`, `driver_close_test lazy_created_configuration`; mutant `closed-configuration-unchecked`).
- Whether a created group's close supersedes its founding record is read from the record the log holds, not from the founding the Worker was handed, so a group founded with roles or limits is released by a process that recovered it too, and a group recovered before its first close closes into the table (`driver_close_test lazy_created_founding_recovered`, `lazy_created_killed`; mutants `founding-from-options`, `founding-ignores-log`).

## 2026-12-02

### Changed

- A lone voter defers its election NoOp ([docs/mechanisms/lazy-noop.md](docs/mechanisms/lazy-noop.md); Detent D176, Xapiand's clean close (b)). When the elected node is the lone voter, its durable commit index is its last index, and a batch holds two entries (`retained.batch_entries >= 2`, so the NoOp rides with the first write), `become_leader` leads at once (RoleChanged once the ballot is durable) and appends no NoOp: an open without a closed record costs one journal batch, the ballot, where it cost two. The NoOp goes ahead of the first write in the same batch; `ChangeMembership` appends it and answers `NotReady` until it commits; the new `AppendNoOp` event (`Driver::append_noop`) appends it on the host's request, `Current` once the term has its entry. Reads on such a leader are admitted at its commit index, its last index, follower reads included. Every other election appends the NoOp as before: several voters, the D4 TimeoutNow target whose commit lags its log, a recovery with commit below last, one entry per batch. The first write's index is unchanged, base + 2 (`lazy_noop_test`; `membership_test` D4; mutants `lazy-any-commit`, `lazy-ignores-batch`, `change-skips-noop`, `lazy-refuses-reads`).
- A group whose batches after its checkpoint hold only hard state (a lazy leader's ballot) closes into the host's table ([docs/mechanisms/lazy-noop.md](docs/mechanisms/lazy-noop.md)): the table record carries the durable hard state (RFTHARD1, 36 bytes, journal's `Store::close(closed)` at the pinned `dbd0dc4`) and the log forgets the ballot batches; before, the group was released. A log change after the checkpoint still releases. Recovery from such a record, from the table or from the record a reopen restages in the log, takes the later of the bundle's and the record's hard state (`Recovery::supersede`), so a new process elects the term after the ballot's (`driver_close_test` `lazy_close`, `lazy_kill_after_reopen`, `lazy_created_close`, `lazy_append_noop`; mutants `closed-bundle-only`, `closed-table-only`, `supersede-drops-vote`, `ballot-close-ignores-log`).
- `Worker::continuation_pack(limits, retained)` names the pack `validate_configuration` checks against `AdmissionLimits::control_pool`: a campaigning Tick's three appends at journal's append footprint, whose manifest bound is an owned manifest's since journal-clean-close (`24 + n + 336` bytes, 4 more per append than before the pin to `dbd0dc4`), 1191 bytes and 3 entries at `worker_test`'s limits (`worker_test --continuation-pack`; mutant `pack-pre-clean-close-bound`).
- `save_join_key(io, key)` and `Joined::save(io)` take the identity directory's completion `IO` (a `PosixIO` built with the journal's flush mode) in place of a path, and return nothing; `joined_files(directory)` gives the paths a Peer context loads. The IO creates every file in its mode, so the CA and certificate are 0600 under a default `PosixIO`, and a `PosixIO` refuses a directory another user owns or can write, as the journal's does; the key is refused, naming it, before its first byte when the IO's mode lets others read it.

### Fixed

- A joined node's identity files are as durable as its journal ([docs/mechanisms/admission.md](docs/mechanisms/admission.md), Joining). `save_join_key` and `Joined::save` synced the files and their directory with a raw `fsync`, outside the journal's flush mode: on macOS that leaves the bytes in the drive's cache, so a power cut after a join could lose the node's key or certificate while the journal, in full mode, kept its records. They now write through a completion `IO` and sync with its calls (`F_FULLFSYNC` in full mode on macOS, `fsync` on Linux): every file is staged and synced, the key and CA renamed and the directory synced, then the certificate renamed and the directory synced, so a power cut leaves each file absent or whole and the certificate new only with the key and CA new (`admission_nodes_test save`, the sync seam by value; `crash`, faultlab at every cut; mutants `save-raw-fsync`, `save-no-directory-sync`).

## 2026-12-01

### Changed

- `HostTransport(loops, bulk, tls, pins, cluster, addresses, options)` ([docs/mechanisms/host-transport.md](docs/mechanisms/host-transport.md), Bulk loops): a host runs 1 to 4,096 bulk loops beside its group loops, and they carry no group. A peer node's Bulk connection, its call table, the fetch reader and the reply's writes run on `bulk_loop_of_node(node)`; Control and groups stay on `loop_of_node(node)` and `loop_of_group(id)`. `call`, `fetch`, `hold`, `release` and `stop(RpcCall)` run on the bulk loop; `admit_node` and `remove_node` still run on the node's group loop and reach the bulk loop themselves. Loop indexes `loops()` to `loops() + bulk_loops() - 1` are the bulk loops in `stats` and `link_stats`. A send the kernel holds on Bulk (macOS's `sosend` sleeping in its cluster allocation, seconds on CI) now holds fetches and transfers, never heartbeats. `Links::owner` takes the hello's lane, and an accept reads the hello before it moves (`rpc_host_test fetch-stall` and `bulk-loops`; mutants `bulk-on-group-loops`, `accept-by-node`, `remove-control-only`).

### Fixed

- A learner's first install flight installs ([docs/mechanisms/snapshot-channel.md](docs/mechanisms/snapshot-channel.md)). `SnapshotChannel` stamped a received frame's transfer with its own clock, the last `run_one` tick, which is zero on a channel that never ticked: the Driver creates a learner's channel at its first frame, so the Begin was stamped at 0 and the tick right after it, on a loop clock past `snapshot_timeout`, closed the session as idle and canceled the transfer. The leader's flight then waited out its `snapshot_timeout` (60 s by default) and the second flight installed. A frame now marks its transfer heard and the next `run_one` stamps it at its tick, so a stale clock, a resting group's included, never ends a live transfer; a flight that genuinely fails still ends at the leader's `snapshot_timeout` and retries (`snapshot_first_flight_test first`, `gone`, `corrupt`; Xapiand B39).
- A received `TimeoutNow` reserves the no-op and commit that a sole voter's immediate win appends, as a `Tick` does, so a lone-voter leader's handoff to a promoted learner commits instead of fencing on "persistence lacks preowned reservation" (`membership_test`, lone-voter handoff on Workers and on Cores, and an admission audit; Xapiand B28).

### Added

- `Driver::create_from_capture(id, identity, capture, term)` ([docs/DRIVER.md](docs/DRIVER.md), Create from a capture): founds a group whose base checkpoint is an application capture, at the capture's `(through, term)`, with hard state `{term, no vote, commit through}` (`term` at least the capture's), epoch 0, and the configuration and founding roles from `GroupOptions`, as `create`. The group's first record is that checkpoint, published at storage sequence 1 over journal's `Store::found` (journal pinned at `dbd0dc4`, completion at `9ca83cc`, faultlab at `0d1d33d`): a power cut before its turn barrier reopens the group absent, after it whole, never at base 0, term 0. It completes once that record is durable and `Start` delivered; `Start` campaigns at `term + 1`. A group the host or the Driver holds fails with the new `exists`, a term below the capture's with `std::invalid_argument`, before any IO; a cancel or a capture's throw before the publication leaves the group absent and the row fenced, with no Sink `Fenced` (`driver_found_test`, cases `found`, `refused`, `abandoned` and `cut`; mutant `found-by-create`).
- `Driver::leave(id)` ([docs/DRIVER.md](docs/DRIVER.md), Leave and rejoin): closes the group as `close` does and then, on its loop, deletes what the host keeps of it, closed into the table or released, its log records, checkpoint and image (journal's `Host::delete_group`, journal pinned at `cf2bebb`), so the node rejoins as a new learner incarnation whose `create` starts the group empty. While the group's records wait for a turn, the delete waits for that turn; a group in doubt (a failed close, or a first delete commit failing with any errno), or a failed turn driver, fails it with `close_in_doubt` until the host reopens; a failure after that commit leaves the group deleted and fails the leave with the host's `std::system_error`, and a repeated leave completes. On an id not open it deletes the group the host keeps, and completes for one it does not hold. A power cut keeps the whole old replica or none (`driver_leave_test`, cases `in_doubt_nospace` and `past_commit` for the errors; mutants `leave-skips-delete` and `leave-no-retry`).

## 2026-11-30

### Changed

- Pipelined proposals ([docs/DRIVER.md](docs/DRIVER.md), Pipelined proposals): a leader's Core accepts a proposal while a batch persists and stages it for its next batch, up to `Flow::pipeline` proposals accepted and not yet placed (`GroupOptions::scheduling.flow.pipeline` on a Driver) and `Flow::window_bytes` and one append frame (`Flow::frame_bytes`, else 64 KiB) staged. The next batch carries every staged proposal, with the commit index when an acknowledgement advanced it, so a group at depth N writes up to N proposals per leader barrier where it wrote one; before, Core refused a proposal while anything persisted (`Busy`) and the Driver held it. Nothing staged is in the log: a leader that steps down refuses its staged proposals with `NotLeader`. The default `Flow{}` keeps depth 1, which stages nothing: each proposal persists alone, as before. `Core::proposals_in_flight()`, `staged()`, `staged_bytes()` and `takes(bytes)` expose the state; the Worker funds the staged batch with one append permit (`driver_pipeline_test`, docs/perf/driver-pipeline.md).

## 2026-11-25

### Added

- `Driver::recover(id, restore, closed, accept)` ([docs/DRIVER.md](docs/DRIVER.md), Recover gate): before Start, a recovered log that retains none of the `accept` boundaries (`Core::retains_suffix`, now public) fences the group and fails the call with `recover_refused`, a `fenced` carrying the log's base boundary, last index and membership; its reason reads `consensus: the recovered log retains no accepted boundary: base (B, term T), last L`. Nothing that changes consensus state runs first (no election, vote, append, checkpoint or term record), so a refused lone voter no longer gains a term and a NoOp per retry, and a refused follower grants no vote. An empty `accept` is no gate; the other `recover` overloads and `Worker::recover` are unchanged. `Worker::retains_suffix` exposes the predicate (`driver_test recover_gate_*`, mutant `gate-after-start`).

## 2026-11-24

### Added

- `Driver::GroupState::last`: the group's log end, the Worker's `last_index()`, so a consumer reads it right after `recover` returns (from a plain log, a closed record, or a checkpoint plus a tail) and compares it with what it already applied. `GroupState` gains the field after `applied`; nothing else changes (`driver_test group_last`, `driver_close_test group_last_closed`).
- Follower reads ([docs/mechanisms/follower-read.md](docs/mechanisms/follower-read.md)): `Read` at a follower is forwarded to its leader (`ReadIndexRequest`, DTC2 kind 12), which confirms its leadership with its usual quorum probe and answers its commit index (`ReadIndexResponse`, kind 13); the follower emits `ReadReady` once it applied that index. Before, a follower refused every `Read` with `NotLeader`. The leader's refusals reach the follower at once with their reason (`NotReady`, `Busy`, `NotLeader`); a change of the follower's term or leader refuses `NotLeader` at once; and a read neither answered and applied within `election_max` of its send refuses `NotLeader`. A read is named by `Start::nonce`, a random value the host draws at each start (the Driver does), and a token, so a follower restarted in the same term never takes an answer meant for a read before its restart. With `Start{}` (no nonce) a follower keeps refusing, as before. A follower holding a read does not rest, and its deadline is in `next_deadline()` (`follower_read_test`).

## 2026-11-23

### Added

- `WorkerLimits::flow` ([docs/DRIVER.md](docs/DRIVER.md), Replication flow): the `Flow` of every `Core` a `Worker` builds, so a Driver host sets it in `GroupOptions::scheduling.flow`. The default is `Flow{}`, as before. With `Flow{4, 4 << 20, 256 << 10}` a leader keeps up to four appends of at most 256 KiB in flight to each verified follower, where one flight of up to `rpc_bytes` was the only choice (at 10 ms round trip, 256 KiB per flight moves 16 MB/s, four move 64). A `Flow` with no pipeline or window is refused when the group opens (`driver_test flow_reaches_core`).

## 2026-11-21

### Added

- `PeerOptions::wake` ([docs/mechanisms/peers-wake.md](docs/mechanisms/peers-wake.md)): a `std::function<void()>`, empty by default, that `Peers` calls on its executor whenever a frame or event leaves the owner work: a Control input retained for `admit()`, a Bulk frame the snapshot channel took, ran or refused, a snapshot frame written, a Bulk session opened or lost (a fetch's second deadline included). It is called before the owner could see that work and never otherwise: not at rest, not for dials, Control lanes, fetch frames or fetch completions, and never from inside a call the host made into `Peers`. The host may call back into `Peers` from it. A host loop can now sleep until it is called or the Worker's next deadline; before, a Control frame waited for the owner's next turn with nothing to wake it (`peers_wake_test`).

### Fixed

- With `Timing::quiesce`, a leader no longer rests while a woken follower's election timer runs ([docs/mechanisms/quiescence.md](docs/mechanisms/quiescence.md), Rest). A member's pre-vote (a removed member's, which campaigns on) wakes the leader and its followers alike; when the leader's heartbeat reached a follower still at rest, the follower's acknowledgement on waking found the leader awake and changed nothing, so the leader rested with that follower's timer running. The follower then won a pre-vote against the live leader and deposed it, and the group was leaderless until the next election (`driver_replace_test 1 1080 quiesce`, no leader when the settle window closed). A follower that leaves rest under its leader on a wake, or on a stale frame that adds nothing to its log or commit, now re-acknowledges its log at once (or once its persistence completes) and after every heartbeat interval without a frame from that leader, until a frame rests it again; a leader that hears it rests again only on that follower's answer to a later frame. A leader so rests over a running election timer for at most a heartbeat interval, including when the follower was woken while persisting the commit that rested it, or its acknowledgement overtook its answer or was lost, or a stale frame woke it (`quiescence_test`). `driver_replace_test [seeds] [first] quiesce` runs the replacement with groups at rest.
- A replacement no longer fences its leader with "persistence lacks preowned reservation" when the core removes the leaving member (D3). The core proposed that removal from whichever event drove it after the promotion committed: a leader's `Tick`, which the Worker admitted with no append reservation, or the `Persisted` after an `AppendResponse` whose one hard-state append the commit had used. Only an admitted `Tick` proposes it now, and the Worker plans a leader's `Tick` as that change (`Core::removal()`: its configuration append and the commit continuation), so the removal follows the promotion's commit by at most a heartbeat. `driver_replace_test` runs the replacement through the Driver (add, promote beside any voting member, the leader or a witness included, remove) over 1000 seeds with delayed, dropped and duplicated messages and leadership transfers.

## 2026-11-20

### Fixed

- A leader paces each follower's appends to its path ([docs/mechanisms/append-pacing.md](docs/mechanisms/append-pacing.md)). A frame starts at 64 KiB, doubles on a fast answer up to `rpc_bytes`, scales down to what is answered within half the shorter of `rpc_timeout` and `election_min`, and drops back to 64 KiB when a flight times out. Before, a Driver group (built with `Flow{}`) sent appends of up to `rpc_bytes` (2 MiB). Over a path that moves about 0.5 MB/s (TCP under 1% loss at 40 ms round trip), one such append held the connection for about 4 s. The followers then campaigned, the leader's CheckQuorum stepped it down, and each timeout resent the whole batch, so a full window stopped committing (`full_window_stall_test`). No API or wire format changes.

### Added

- A Driver group installs snapshots ([docs/DRIVER.md](docs/DRIVER.md), Install): a group opened with `GroupOptions::snapshots` runs its own `SnapshotChannel`. Its RFTXFR01 frames go out as the Sink's `SendTransfer` (`transport::send_transfer` puts each on Bulk as a data frame) and come in through `Driver::transfer` (`transport::is_transfer` tells them from Raft messages). The application validates the durable, CRC-checked image at the Sink's `ValidateImage` and answers `validated` or `validation_failed`; a refused image leaves the follower's state as it was. `ActivateImage` replaces the Sink's `ActivateInstall` and, like `ValidateImage`, carries a reader of the image for the call (`Worker::snapshot_image`). A crash at any of the follower's disk operations recovers its old checkpoint or the installed image (`driver_install_test crash`); the Driver simulation installs under its faults, and `consensus_transport_groups_install` installs over the host transport. A resting group wakes for its incoming image's receive timeout, so an image whose source is gone ends at `snapshot_timeout` and the follower's `repair` and `checkpoint` go on (`driver_install_test orphan`).

- A closed group reopens without an election when its leader is unchanged ([docs/mechanisms/quiescence.md](docs/mechanisms/quiescence.md)). `Core::closed_state()` gives a replica's closed state once it rests at a checkpoint covering applied (hard state, last log index and term, membership and its index, the leader it knew); `encode_closed_state` and `decode_closed_state` carry it as `RFTCLOS1` (192 bytes for a lone voter, 240 for a three-voter member, CRC32C, bound to the journal group, its incarnation and the member incarnation). `Core::reopen(closed)` before `Start` resumes the closed term (leading it, or following its leader) when the record matches the recovered state, and the first batch after it carries the hard state with the first write: a reopened lone voter's first write costs two barriers, as on an open group, instead of five (`simulation_test`, `closing` cases).
- `Driver::closed_state(id)` gives a group's closed state as `RFTCLOS1` bytes bound to the host table's incarnation of the group, and `Driver::recover(id, restore, closed)` reopens with them; `Worker::closed_state()` and `Worker::reopen(closed)` forward to the Core. A request issued with a reopening recover costs a lone voter two barriers, as on an open group, against five without the record (`driver_close_test reopen_barriers`).
- Idle groups rest ([docs/mechanisms/quiescence.md](docs/mechanisms/quiescence.md), Rest). With `Timing::quiesce`, a leader whose every replica acknowledged its whole log and commit sends no heartbeat and runs no CheckQuorum, and a follower whose leader's commit covers its log stops its election timer: an idle group arms no timer. New events `Wake{}` (ends a rest) and `LeaderGone{node}` (the host's node-pair detector lost `node`: a follower of a leader there elects within its timeout); `Driver::wake(id)` and `Driver::leader_gone(node)`, which raises it at every open group following a leader on `node` (`driver_test leader_gone`, `simulation_test` quiescence cases, half of the random seeds quiescent). A new message `Gone{term}` (wire tag 9) covers a replica stopped on a live node: a fenced group's Driver sends it to the group's other members, and a follower of that replica handles it as `LeaderGone` (`driver_test fence_tells_peers`, `groups_test driver`). Off by default: a host enables it only with a detector.
- `HostTransport::on_node_gone(loop, fn)`: the node-pair failure detector. When a peer node's Control connection ends (keepalive 1 s, `dead_after` 5 s), every loop hears the node id once (`HostTransportStats::gone`); wired to `Driver::leader_gone`, it elects the groups a lost node led (`groups_test driver`). `Driver::GroupState::resting` says whether a group is at rest.
- [docs/perf/quiescence-idle-cpu.md](docs/perf/quiescence-idle-cpu.md): idle CPU at 1M groups on one host (`driver_close_test idle_cpu`). At rest: 0 wakes/s, 0 timers armed, 0.1 ns of CPU per group per second; with per-group heartbeats: 1,000 wakes/s, about 168 us per group per second on the leader's side, 168 s of CPU per second at 1M groups.
- Multicast seeds ([docs/mechanisms/seeds.md](docs/mechanisms/seeds.md)): `transport::Seeds` announces a node's services (each a name and its port, up to 8 per host) by UDP multicast on the Xapian-era group and port (239.192.168.1:58880), and offers the services a listener asks for as seeds to dial over TLS, each failed dial backing off from 1 s to 60 s per dial target (source address and services, never the announcer-chosen sender), at most 16 targets per source address. The datagram, `DTSD0001` (`seeds_codec.h`), is bounded at 512 bytes and versioned; malformed, oversized, wrong-version and other-cluster datagrams are counted and dropped. Unavailable multicast is reported once through `on_unavailable` and nothing throws; a failed setup is retried with backoff, and a failing receive backs off instead of spinning. The tests fail instead of skipping where `CI` is set. Its decoder has a libFuzzer target (`consensus_fuzz_seeds`) whose corpus replays in ctest.

### Changed

- Nodes join and leave a running host transport ([docs/mechanisms/admission.md](docs/mechanisms/admission.md)): `HostTransport::admit_node(node, address, pin)` routes a node's dials and pins it, and `remove_node(node)` refuses its certificates, aborts its links and ends its calls. `NodePins` copies share one directory, safe from any thread, and name each refusal (`PinRefused`, `PinFault`, `refused()`). A certificate no pin names goes to the trust policy: by default the cluster CA (D149), which admits a certificate the context's CA signed whose URI names a node of the local certificate's cluster and records its pin at first join; `pre_approved_pins()` admits only pins. A pinned node's other certificates are refused (`repinned`), and a removed node's (`removed`) until it is admitted again. A node with no key or certificate joins with the cluster's join token (`admission_join.h`, D150): it makes its own key, pins the CA by the token's fingerprint, and an `Issuer` holding the CA key signs its certificate for the token's secret; a wrong or missing token is refused (`JoinFault::token`). With the default, a certificate the CA signed that names no node of the cluster is refused as `cluster` ("the trust policy refused it: cluster"); a local certificate that names no node leaves only pins admitting, as before.
- A Worker no longer counts an installed image waiting for its activation as runnable work: it ran reclaim maintenance every turn while the application held a Committed range, a hot loop on a Driver whose IO completes at once.
- An idle three-voter leader holds 8.4 KB less: `Core`'s per-peer flights are a vector, not a deque that kept a 4 KiB block per peer while idle (100,000 leaders' RSS 2,143 to 1,306 MB, `driver_close_test idle_cpu`, [docs/perf/idle-bytes.md](docs/perf/idle-bytes.md)).
- An idle row is 1,104 B smaller: 5,703 B through the Driver at its checkpoint, from 6,807 B ([docs/perf/idle-bytes.md](docs/perf/idle-bytes.md)). The Core's and the Worker's rare state (a checkpoint capture, a snapshot installation and result, a transfer, the founding roles) is allocated only while in use; `sizeof(Core)` 1,688 to 1,008 B, `sizeof(Worker)` 1,832 to 1,416 B.
- The `Propose` and `ChangeMembership` admission plans reserve the hard state with the entry, since a reopened replica's first batch carries its term record; before, the journal refused that batch ("foreign or oversized append reservation") and fenced the group.
- A Worker on a journal host refuses at construction (`std::invalid_argument`, "worker batch exceeds the host's turn room") a configuration whose largest record exceeds one empty segment of the host's turn log (D132): a batch of `Limits::rpc_entries` and `rpc_bytes` (or `WorkerLimits::follower_batch_*` when larger), or the founding record. Before, it reached the journal and fenced its group at the first append. A caller sets segments big enough for the batch, or lower `rpc_bytes` (and `command_bytes`, which it must not exceed); the default 2 MiB rpc batch needs 64 MiB segments or lower limits. A merged `Receive` a caller submits beyond the operating limits can still fence its group (`worker_test --turn-room`).

### Fixed

- A host connection's writes never raise `SIGPIPE` ([docs/mechanisms/host-connection.md](docs/mechanisms/host-connection.md)): OpenSSL writes through the connection's own BIO, which sends with `MSG_NOSIGNAL`, instead of the socket BIO's `write()`; a write to a peer that closed fails with `EPIPE`. Before, a host that did not ignore `SIGPIPE` died on Linux when a peer closed during a write (a refused handshake's hello, say); hosts no longer need to ignore it, and `SO_NOSIGPIPE` is gone.

## 2026-11-19

### Changed

- The journal pin moves to journal:9e11713, past journal-reopen-closed (journal:4d364f1) and journal-close-in-doubt (journal:8c92ed9), and completion to completion:d8b538c, journal's own. Durable syncs go through `IO::sync_files` and `IO::sync_data_files`.
- A closing Worker hands its shared group back to the host once drained: closed into the host's table when its last record is a checkpoint covering every batch (`Host::close_group`, `TurnDriver::forget`), otherwise released when its Store ends. The Driver settles the host after erasing a row, so a released group is parked at once. A closed id recovers in the same live host, and 10,000 covered rows closed leave the process heap where it was (`driver_close_test closed_bytes`).
- A close whose table commit fails fences the row and releases it; the host keeps the group in doubt, so `create` and `recover` of that id on any Driver over that host complete with `close_in_doubt` (journal's EIO from `Host::hold`) until the host reopens, since the table may hold the group closed and a record appended live would be lost at the next restart (`driver_close_test failed_close`, `second_driver`).
- Exit waits for running lookups ([docs/mechanisms/peer-dns.md](docs/mechanisms/peer-dns.md)): the process's lookup threads close from an atexit handler, which waits for each running resolver to return, so a stuck `getaddrinfo` delays exit by up to the system resolver's timeout, and a resolver or delivery must not call `std::exit`. Fork is not supported: a forked child must exec or `_exit` before it uses a `Peers` or a `Lookup`.

### Fixed

- A throw that ends the Driver's loop (one a step does not catch) completes every waiting call with `task::cancelled`, as a stop does, instead of leaving it suspended (`driver_close_test close_crash`); under `consensus::run` the throw reaches the caller and the Driver stays stopped (`entry_throw`).
- A checkpoint whose peak (its bundle bound plus its application cap) exceeds the replacement pool fails at once with `checkpoint_exceeds_pool` instead of waiting forever and blocking the calls behind it.
- The leader starts an install only after a peer refuses an append at or below its base. A next index there for any other reason, a flight timeout or the leader's own checkpoint, first appends at the base, so a peer that already holds the entries catches up within rpc_timeout of a heal instead of waiting out snapshot_timeout (60 s) (`consensus_test heal_after_checkpoint_past_stale_match`).
- A `LookupThreads::start` that throws while making a thread's list entry no longer leaves its lookup queued: the entry is made inside the try, so no resolver runs for a caller that saw the exception (`test/transport/resolve_test.cc`, case `start_fails`, fails `start()` at each of its allocations).

## 2026-11-18

### Fixed

- A wave of groups opened at once no longer fences them: the journal pin moves to journal:4272229, whose turns are bounded to one segment (a turn takes what one fresh segment encodes; a record that can't encode alone fails only its group). `test/wave_open_test.cc` opens 64 and 256 groups at once, all committed, 0 fenced.

## 2026-11-17

### Added

- The host transport's `HostTransportStats::visited`: the groups a feed examined to choose its
  frames, one per frame; and `HostTransportStats::uncredited`, a level: the data bytes a loop's
  connections sent that their peers have not credited yet.

- Identity on the host transport ([docs/mechanisms/host-transport.md](docs/mechanisms/host-transport.md),
  Identity): the host stores its groups (`store`, `forget`); each group opens per connection by
  an exchange of its cluster, group identity, epoch and profile; and a message frame reaches
  `Deliver` only for a stored group, opened on that connection, to the incarnation held here,
  from a source whose node is the connection's where the membership (`member_of`, now
  required) names it (R7). `admit` and `open_fault` are the rule as values. `store` refuses a
  zero cluster, group or epoch, and a connection's `on_read` also follows a read that fails
  after handing frames over, so they leave under their own connection.

### Changed

- The host transport feeds a connection from ready rings ([docs/mechanisms/host-transport.md](docs/mechanisms/host-transport.md),
  Send): one pop per frame instead of a walk of every group with something queued or uncredited,
  so a feed's work no longer grows with the groups a host stores (at 10,000 groups a loop
  stalled past `dead_after`). Round robin is in the order groups became ready. Every per-group
  table is one `GroupTable`, an idle group's open is held by value, and its opens matched per
  connection, so an idle group holds less (Tables). What the receiver owes back, credit and
  `closed`, goes as each batch's vector of records, repaid in order, with no per-group table.

- The RPC lane's codec and call machinery ([docs/mechanisms/rpc-lane.md](docs/mechanisms/rpc-lane.md)):
  `transport/rpc.h` encodes and checks its six frame kinds, keeps one connection's call table
  (ids, credit, deadlines, `Drain`), and draws credit from thread-safe host pools with an atomic
  `ByteBudget::renew`. It does no I/O and is not yet on Bulk.
- The host transport ([docs/mechanisms/host-transport.md](docs/mechanisms/host-transport.md)),
  beside `Peers`: `transport/host_transport.h` shares a Control and a Bulk connection per peer
  node among every group, each connection on the loop its node places on. Frames reach their
  group's loop in one post per read; senders keep per-group queues with credit and control
  frames first, round robin across groups. `send_message` and `receive_message` wire the
  Driver's Sink `Send` and `receive` to it. `Connection` gains `on_read`, `on_drained`
  and `rehome()`; each write wait, `close_notify`'s included, ends the connection after
  `dead_after` only when the socket's send queue did not drain during it; `Links` moves an accept to the loop that owns its peer.
- The host connection ([docs/mechanisms/host-connection.md](docs/mechanisms/host-connection.md)),
  beside `Peers`: `transport/connection.h` drives OpenSSL on the non-blocking socket with
  released buffers, length-prefixed frames, a keepalive per connection and a graceful close
  (queued frames, then `close_notify`); `transport/node_pins.h` pins one certificate per node
  per host; `transport/node_hello.h` is the DTHL0002 hello with the RPC lane's version range;
  `transport/links.h` dials, accepts and settles duplicate dials before any frame.
- `transport/deadline.h`: `late_deadline`, the one rule for a transport deadline that fires
  late after a process stop (extend once by the lateness, capped at one timeout).

### Fixed

- The host transport's loops no longer race, as ThreadSanitizer sees it, on the TLS context's
  certificates: `Links` caches their extensions (`cache_certificates`) before any loop
  handshakes, instead of the first handshake caching the CA's while another loop reads it.
- A loop's `HostTransportStats` count a read before its cross-loop posts, so a snapshot that
  loads `posts` first never shows more than `L - 1` posts a read.

## 2026-11-16

### Added

- `consensus::Driver` (`driver.h`, [docs/DRIVER.md](docs/DRIVER.md)): one per reactor loop, it
  steps each group only on work and exposes `create`, `recover`, `propose`, `committed`,
  `change_membership`, `transfer_leadership`, `repair`, `checkpoint`, `read` and `close` as
  `task::task` calls, with a Sink for what no caller awaits. `consensus::run` is the blocking
  entry over it. The Worker pump API stays beside it.
- `Core::next_deadline()`, `Core::term_at()` and `Core::leader()`.
- `Worker::runnable()`: `run_one` has work beyond a Tick (a record to persist, finished IO, a
  completion, runnable maintenance), so a driver steps the group again.
- `Worker::fence(reason)`: the host fences a group whose action handler failed partway.

### Changed

- A lone voter (the only voting member) is due to campaign at `Start`, so its first proposal
  after create or recover needs no election timeout.
- A leader with no peers arms no heartbeat.
- A leader rejects a membership change that turns a witness incarnation into a learner or
  voter (`InvalidMembership`): the witness never applied its ranges, so it leaves by removal
  and rejoins under a new incarnation.
- `SnapshotChannel` allocates a frame's buffer when its length prefix arrives and frees it once
  processed: an idle channel holds no 64 KiB array per peer. Its transfer state (a send, a
  receive, pending frames, a peer's last result) is allocated only while in use, so an idle
  three-voter channel holds 296 bytes instead of 1,648.
- The journal pin moves to journal:7c08540; the Worker's shared constructor takes a
  `journal::Host` and its migration calls are gone.

## 2026-11-15

### Fixed

- A leader counts a late append success: when a round trip outlasts `rpc_timeout` and the
  flight is re-sent, the follower's answer to the superseded flight still advances its matched
  index, since a success in the leader's term proves the follower holds the log through it.
  Before, the late answer was dropped as unmatched, so a loaded event loop (5 ms of CPU per
  cycle against a 40 ms `rpc_timeout`) re-sent forever and committed nothing. A late failure,
  a success past the leader's log, and any answer from an older term still change nothing.
  No API or wire change.

## 2026-11-13

### Added

- A fetch lane on `Peers`: `fetch(peer, name, done)` asks a peer for a named file and
  `done(error, bytes)` gets its exact bytes, `nullopt` when the peer holds none, or an error
  (`not_connected`, `timed_out`, `connection_aborted`, ...), once, on the owner executor. The
  peer answers through `PeerOptions::reader`, a host function from a name to optional bytes.
  Requests and replies are new `DTFT0001` frames on the bulk lane beside snapshot transfer
  frames (`fetch.h`); a reply spans as many lane frames as it needs, each charged to the
  shared byte budgets one frame at a time. `PeerOptions::fetches` (4) bounds a voter's fetches
  awaiting one peer, `fetch_bytes` (64 MiB) a reply, and `fetch_deadline` (30 s) the wait; a reply still unfinished a deadline after its fetch failed
  closes the bulk lane, since its peer is hung or gone.
  A voter on an older consensus closes the bulk lane on a fetch frame. `PeerStats` counts
  `fetched`, `fetch_failures` and `served`; `PeerOccupancy` counts `fetches` and `serving`.
  See [docs/mechanisms/peer-fetch.md](docs/mechanisms/peer-fetch.md).

## 2026-11-11

### Changed

- A `Peers` whose `PeerOptions::listen` is `::` opens its acceptor with `v6_only` off, so one
  socket serves IPv4 and IPv6 peers on every OS, FreeBSD's v6-only default included. Other listen
  addresses bind as before.
- `PeerOptions::addresses` maps each peer to a `PeerAddress{host, port}`: an IP literal, or a
  host name looked up on a lookup thread of its own (`resolve.h`). A dial of a cached name goes
  to the cached addresses at once while a lookup refreshes them; only a name with none waits, up
  to `resolve_deadline` (1 s), which also spaces lookups of one name. A hung resolver parks one
  thread per name and blocks nothing else. `resolver` (default
  `system_resolver`, `getaddrinfo`) is injectable. Callers that set endpoints pass
  `{address.to_string(), port}`.
- A dial tries every resolved address, IPv6 and IPv4 interleaved, starting the next one
  `stagger` (250 ms) after the one before (RFC 8305); the first to connect wins.
- A dial pins only the peer it dialed, so an address that reaches another voter is refused at
  the handshake before either end admits a hello; the next dial of that peer starts after it.
- `PeerStats` counts `lookups`, `lookup_failures` and `lookup_timeouts` (uncached dials whose
  lookup was late);
  `PeerOccupancy::lookups` counts lookups in flight. See
  [docs/mechanisms/peer-dns.md](docs/mechanisms/peer-dns.md).

## 2026-11-02

### Changed

- The completion test and bench await completion's driver as `task::task<void>`: `AsioCompletionDriver`
  now takes a `task::asio_scheduler&` and its `run()` returns `task::task<void>` (completion's
  `phase/task-driver`). The test's coroutines, sockets and timers move to `task::await_asio`, and its
  cancel request (10 ms into a 100 ms held drive) is a `task::cancel_token` the drive still outlives.
  The two targets link `completion::asio`, and the standalone build sets `COMPLETION_ASIO`. The
  library headers are unchanged.
- Pins journal at `d6d009e`, its `main` head, which pins completion at `576618d`, its `main` head
  (the task driver, with task pinned at its C3 head).
- Pins journal at `c38f708`, its head, which pins completion at `e2c6474` (completion's
  metrics and allocators pins at their heads).

## 2026-11-01

The library's code is unchanged; its journal and reactor pins move, the demo commits its
proposal, and the README changes.

### Changed

- The journal pin moves from `cb66f3d` to `eb99e70` (`6e2b73f`, `35c0f66`). journal fetches
  allocators and crc32c: its `crc32c()` and `Checksum` forward to `kronuz::crc32c` and store the
  same bytes. Its completion pin moves to `42e74ea`, which returns macOS barrier errors other
  than `ENOTSUP`, `EOPNOTSUPP` or `ENOTTY`, where they were retried into success, and brings
  completion's single owner lock and metrics' `AtomicCounter` alias.
- The reactor pin of the optional `consensus::transport` target moves from `e19afd9` to
  `c6b2c3e` (`6e2b73f`, `35c0f66`). Timer and posted-callback exceptions go to `L_EXC`, and a
  repeating `PeriodicTimer` rearms before it propagates one (`fe8c5ce`). The range also removes
  reactor's worker pools and changes the `TcpServer` and `UdpServer` constructors (`67e22a6`);
  the transport uses only `reactor::tls`, so its API is unchanged.
- The README follows the family README standard (`d82be69`): the sections in the standard's
  order, a FetchContent snippet pinned to a commit, and a quick start that is a complete
  single-voter program with its output, whose `Tick` carries an election delay inside `Timing`'s
  bounds. The retained-state notes move to `docs/RETAINED-STATE.md`. The diagram runs top to
  bottom (803 x 562) and reads on light and dark pages (`5796699`).

### Added

- A Performance section in the README (`793a203`), from `consensus_worker_checkpoint_bench` at
  `6e2b73f` on the Intel Core i9-9980HK, the range over three runs: with 64 to 65,535 retained
  commands of 1 KiB and a 1 MiB image, a whole checkpoint takes 217 to 409 ms, the core freeze
  148 to 342 ms, and the longest frozen turn 84 to 88 ms. The Apple M4 Pro runs did not repeat,
  so it has no row. There is no comparator: other Raft libraries persist through their own log
  stores and snapshot formats.

### Fixed

- The demo ticked at an election delay of 100, below `Timing::election_min` (1000), so `Core`
  ignored the tick, the lone voter never campaigned, and the demo exited 1 with
  `proposal rejected: 1`. It ticks at 1000, the delay the README's quick start uses, and commits
  its proposal (`259b217`).

### Removed

- `build.cfg`, the output of one local CMake run committed by mistake; no build or document read
  it (`da14acd`).

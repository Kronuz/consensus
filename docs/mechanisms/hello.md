# The node hello: limits and versions

Each host connection starts with one hello per end, `DTHL0003`
(`include/consensus/transport/node_hello.h`), after TLS authenticates the peer's node: the dialer
sends first, the acceptor answers or closes ([host-connection.md](host-connection.md)). Besides
the node, lane, cluster and connection id, it carries the process's boot and the directory
version that admitted it, and what the two ends must agree on before any frame: the RPC lane's
versions, the host transport's wire versions, and the node's ten `Limits`.

## Bytes

Little-endian, 180 bytes:

| Offset | Bytes | Field |
|---|---|---|
| 0 | 8 | `DTHL0003` |
| 8 | 8 | node |
| 16 | 4 | lane: 1 Control, 2 Bulk |
| 20 | 4 | flags: bit 0, the acceptor refuses the connection (a duplicate lane, wire ranges that share none, or `reason`) |
| 24 | 16 | cluster |
| 40 | 16 | connection id |
| 56 | 16 | boot: this process's start, zero for none (M7) |
| 72 | 8 | directory: the directory version that admitted the boot, 0 before admission |
| 80 | 4 | reason: why a refusing acceptor refused the dialer's boot, the caller's code; 0 otherwise |
| 84 | 8 | `rpc_min`, `rpc_max` (u32 each): the RPC lane's versions, `DTRPnnnn` |
| 92 | 8 | `wire_min`, `wire_max` (u32 each): the host transport's frame versions |
| 100 | 80 | the node's `Limits`, u64 each: voters, command_bytes, log_bytes, log_entries, control_entries, rpc_bytes, rpc_entries, reads, uncommitted_entries, members |

`DTHL0003` and its 180 bytes are permanent for the major. `read_hello` reads exactly 180 bytes,
and judges the magic once its 8 bytes arrive, so a later major's shorter hello is refused by name at
once and no later hello can be longer, and the flag bits past bit 0 stay reserved and refused. Later
handshake data goes in a frame after the hellos, sent only at a negotiated wire version that
defines it.

## Refusals

`decode_node_hello` reads the magic as a family, `DTHL`, and a four-digit version apart
(`node_hello_format`, journal's `Format`), before the size, since another version may have
another size. Each refusal of a hello this build does not speak names what it found:

| Hello | Refused as | Message |
|---|---|---|
| another version, `DTHL0004` or `DTHL0002` | `kronuz::journal::Unsupported` | `unsupported DTHL0004: this build reads DTHL0003 through DTHL0003` |
| longer, 181 bytes | `HelloRefused` | `node hello: 181 bytes, DTHL0003 is 180` |
| a reserved flag bit | `HelloRefused` | `node hello: reserved flag bits 2` |
| wire versions sharing none | `WireVersionRefused`, a `HelloRefused` | `node hello: wire versions 2-3 share none with 1-1` |

Wire versions sharing none are refused at both ends, and each end counts one `version_refused`
(`LinkStats`) per refused connection:

| End | Sees | Counts |
|---|---|---|
| the acceptor | the dialer's hello, whose range shares none with its own | `adopt` answers once with its own hello (refusal flag, reason 0, its own `wire_min`/`wire_max`), closes, and counts |
| the dialer | that reply, whose check raises `WireVersionRefused` | `offer` counts it; no link is made at either end |

None is a `Corruption`. Bytes that are no `DTHL` hello, a shorter one, node 0, an unknown lane, a
reason without the refusal flag, a zero cluster or connection id, an empty or inverted version
range, an RPC version above 9999, a limit past `size_t`, and limits that fail `validate_limits`
(the one rule a group's own limits pass, so a zero or inverted limit never reaches a leader) are
`Corruption`. Either way the connection closes before any frame; `LinkStats::version_refused`
counts each named refusal, at the dialer, the acceptor's read and its reply.

Peers' hello, `DTHL0001` (120 bytes, `include/consensus/transport/hello.h`), follows the same rule
through the same `judge_hello`: another version is `unsupported DTHL0002: this build reads DTHL0001
through DTHL0001`, a 121-byte one `peer hello: 121 bytes, DTHL0001 is 120`. It has no flags or
version ranges. Peers reads exactly 120 bytes and judges the magic once its 8 bytes arrive, so a later major's
shorter or longer hello is refused as that version at once.

Peers reports each refused hello or admission, at its listener and its dialer, through
`PeerOptions::refused` as `<site>: <why>` and counts it once. The why is the decoder's message
above, which names the magic received and `DTHL0001`; a hello of another version counts in
`PeerStats::version_refused` and every other refusal in `PeerStats::rejected`. A lane that ends after
admission (end of file, a frame timeout, a closed Bulk session) is no refusal: it counts in
`PeerStats::dropped` and reports nothing. Every ended connection is released, even when the host's
snapshot channel throws while it closes, and a dialer's lane redials.

| Site | Reported as |
|---|---|
| a listener's hello | `peer listener: unsupported DTHL0002: this build reads DTHL0001 through DTHL0001` |
| a dialer's reply | `peer dial to 2: unsupported DTHL0002: this build reads DTHL0001 through DTHL0001` |
| no hello (garbage) | `peer listener: peer hello: not DTHL0001` |
| a failed handshake, a timeout, a pin or an ownership refusal | `peer listener: ` or `peer dial to N: ` and the failure's message |
| a Bulk lane its host's channel cannot take | `peer listener: ` or `peer dial to N: ` and the channel's message |
| too many handshakes pending at accept | `peer listener: 1 handshakes pending of 1, 1 connections` |
| a connection task that fails past its own handling | `peer task: ` and the failure's message |

## The boot check

Every process start is a boot (Xapiand's M7), and the root's directory records the one it admitted
per node. A hello carries the sender's boot and the directory version that admitted it
(`LinkOptions::boot`, `directory`; `HostTransport::boot()` changes them while running, as
admission completes). Each end checks the peer's hello with `LinkOptions::check_boot`, which
answers 0 to admit or a nonzero code to refuse; it is asynchronous and gets the loop, so it may
fetch the directory first when the hello names a version newer than its own, within the handshake
deadline. The acceptor checks before the tie-break and replies with the refusal flag and the code
in `reason`; the dialer calls `LinkOptions::boot_refused(peer, reason)`, so a copy or a stale
restart learns why (`duplicate`, `stale`: the caller's codes) and nothing links. When the lane's
held link carries another boot, the acceptor also checks that held hello again and replaces the
link if the check refuses it now (host-connection.md, A held link of another boot). The dialer also
checks the acceptor's accepting hello and aborts on a refusal, since a copy may be the one
accepting. The acceptor started its link at the reply, so a call it bound there before the abort
ends with the link (`connection_aborted`, or `not_processed` if it never left), as on any lost
connection; the transport does not send it again, and the acceptor dials nothing for it, so it hears
no refusal: `boot_refused` fires only on a dial of its own. `LinkStats::boot_refused` counts both.
With no `check_boot` every boot is admitted, and a zero boot is none.

`check_boot` may be called more than once per hello, and its last call for a peer names the boot
that links. An accepted hello's handling calls it in this order:

1. The newcomer's hello. A refusal ends here: the newcomer hears the code.
2. The held hello, when the lane's held link (or this host's offered dial, its peer's hello read)
   carries another boot. An admission ends here: the tie-break decides, and the held link stays.
3. The newcomer's hello again, when the second call refused the held boot. An admission links
   the newcomer in the held link's place; a refusal refuses it with the code, and a held link
   ends all the same, so nothing of the node stays linked on that lane (an offered dial is left
   to its own check).

A caller may keep state from each call, as Xapiand's root gate keeps the peer's boot: a hello
that links leaves its own boot as the last call's. A refused hello also leaves its own boot last
while another boot stays linked, as it always has, and the hellos of one peer on two lanes, or two
at once on one lane, interleave their calls. The linked boot is `Link::remote.boot` at
`on_established`.

The cost is 28 bytes a hello and one call of the caller's check per connection (two when it
meets a held link of another boot, three when the check refuses that boot), none per frame.

## Versions

Both ranges negotiate by one rule, `negotiate`: the highest version both hold, `min(max_a, max_b)`
when that is at least `max(min_a, min_b)`, else 0.

- **Wire.** Each end speaks `wire_min` to `wire_max` (this build: `wire_floor` 1 to
  `wire_version` 1). `negotiate_wire` gives the connection's version, kept on `Link::wire` as the
  RPC lane's is on `Link::rpc` (`HostTransport::wire(loop, node, lane)` reads it). A 1.0 node
  links to a peer speaking 1-2 at version 1. Ranges that share none are refused:
  `check_node_hello` throws `WireVersionRefused`, naming both ranges. Nothing crosses that
  connection.
- **RPC lane.** `negotiate_rpc`: the lane runs at the negotiated version, or, at 0, it is off on
  that connection and its calls end `protocol_not_supported`, while group frames still flow
  (rpc-lane design T1).

## The floor never rises

`wire_floor` and `rpc_floor` are release 1's lowest versions, 1 each, and the defaults of
`LinkOptions::wire_min` and `rpc_min`. They stay there for the whole major. After release 1, a
change to DTC2 or rpc-lane bytes raises `wire_max` or `rpc_max` and keeps every older encoder and
decoder, so a node restarted on a newer build still links to every older one and they speak the
older version; Xapiand restarts nodes one at a time. A build that dropped an older version would
raise its floor, which this rule forbids within the major.

A host cannot raise its own floor either, or offer a wire version this build does not speak:
`Links` refuses `wire_min` above `wire_floor`, `rpc_min` above `rpc_floor` and `wire_max` above
`wire_version` at construction (`std::invalid_argument`). A test build that plays a newer peer
defines `CONSENSUS_SPOOF_VERSIONS` before it includes the transport (hello_test).

## The write-version knob

consensus carries no feature level: the cluster level belongs to the host (Xapiand's cluster
record; for Detent, its authority group's state). The one knob is the encoding version of the
replicated entries consensus authors, a Configuration entry's membership (`RFTM`):
`encode_membership(m, version)` writes the lowest version that carries `m`, at most `version`,
which defaults to `membership_version`, this build's newest (2). Version 1 has no limits;
version 2 carries them (R16). A host whose peers do not all read version 2 sets the knob to 1,
and a membership with limits is then refused before any byte is written (`limits need version 2,
the host writes 1`). Every version stays readable, so an entry written at 1 decodes to the same
membership on a build that reads both.

The host sets it with `Driver::write_version(v)`, on the loop, at any time: the Driver hands it to
each open group's Worker and to each group it opens later, and the Worker to its Core, keeping it
across the Core's reopens. The Core writes every Configuration entry, a requested change and a
leaving member's removal alike, at `configuration_version()`: the knob, raised to the version of
the committed configuration, since every member holding that entry already read its version. A
requested change the knob cannot carry is rejected as `InvalidMembership` before any byte. A
version this build does not write (0, or past `membership_version`) throws `std::invalid_argument`
at each of the three setters.

## Stored versions

The records consensus stores keep every magic from release 1, and each is read as a family and a
version apart (`storage_detail`'s formats): `RFTINIT` 1-2 (the founding record), `RFTJOIN` 1 (a
joiner's), `RFTBTCH` 1-2 (a batch; 2 holds a Configuration entry), `RFTHARD` 2 (a shared
group's closed hard state), `RFTBCKP` 1-3 (a checkpoint bundle, `checkpoint_format`) and `RFTCLOS`
1 (a closed group's state, `closed_detail::format`). Recovery judges each record's version before it reads anything else,
so an unknown one is `kronuz::journal::Unsupported`, naming the version found and the window read
(`unsupported RFTBTCH3: this build reads RFTBTCH1 through RFTBTCH2`). The refusal leaves the
directory byte-identical, on both paths:

- **An owned journal** replays the batches and restores the checkpoint before it writes anything.
- **A shared Host** (the Driver's path) recovers a group its table holds closed from the table's
  record: the journal calls `admit` on the record, then restores its checkpoint, and reopens the
  group in the table only after both accept (journal's compatibility.md). The Worker judges the
  closed hard state (`RFTHARD`) in `admit`, which covers a closed group with no checkpoint, and the
  checkpoint bundle's `RFTBCKP` as it restores it. A refusal leaves the group closed in the table,
  also after the table's next commit and a restart.

A membership (`RFTM` 1-2) is stored inside those records: in a batch's Configuration entry, a
checkpoint bundle and a closed state; a snapshot transfer's `RFTSNP02` descriptor carries one too. Its version is a 64-bit word after the family, and
`decode_membership` judges it first: another version that fits 32 bits is `Unsupported`, named in
as many digits as it takes (`unsupported RFTM3: this build reads RFTM1 through RFTM2`), and a
larger word is `Corruption`. Recovery lets the refusal through (`retained_detail::payload_valid`
returns false only for damaged bytes), so a store holding one is refused like any unknown record.

## Received versions

A version this build does not read, received from a peer, is a refused frame naming it, as
damaged bytes are: never a throw that reaches the Worker, which would fence the group. One helper,
`received(what, decode)` in membership.h, turns the decoder's `Unsupported` into `Corruption`
named `what: unsupported ...`, so every receiver that closes a session or drops a frame on
`Corruption` refuses it. Each site and its test:

| Received | Site | Refusal | Test |
|---|---|---|---|
| An append's Configuration entry (`RFTM`) | the transport's codec | `control entry: unsupported RFTM3: ...`; the frame is dropped | compat_test `received_membership_versions` |
| The same entry through another transport | `Core::valid_entry` | the append is dropped, the follower keeps its log | compat_test `received_membership_versions` |
| A snapshot `Begin`'s descriptor (`RFTSNP`) | `decode_snapshot` | `snapshot descriptor: unsupported RFTSNP03: ...`; the session closes | worker_test `hostile_transfer_frames` |
| The `RFTM` an `RFTSNP02` descriptor holds | `decode_snapshot` | `snapshot membership: unsupported RFTM3: ...`; the session closes | worker_test `hostile_transfer_frames` |
| A transfer frame (`RFTXFR`), a `Chunk`'s included | `SnapshotChannel::frame_length` as its prefix arrives, `decode_transfer` | `transfer frame: unsupported RFTXFR02: ...`; the session closes | worker_test `hostile_transfer_frames` |
| A Peers fetch frame (`DTFT`) | `decode_fetch` (`is_fetch_frame` takes any version) | `fetch frame: unsupported DTFT0002: ...`; the bulk connection closes | codec_test `fetch_frames` |
| A hello (`DTHL`, Peers' and the node's) | `judge_hello`, `decode_node_hello` | `Unsupported` or `HelloRefused` by name; the link counts `version_refused` | node_hello_test, hello_test |

The host transport hands the Driver any `RFTXFR` version as a transfer (`is_transfer`), so the
channel refuses it by name rather than the RPC codec dropping it unnamed (hello_test `version`). Peers' bulk lane hands
its transfer frames to the same `SnapshotChannel::receive`. The knob keeps a peer from writing a
version a member does not read, so such a frame is a misconfigured host, not a reason to stop.

## Limits and `PeerLimits`

A host states its node's limits in `LinkOptions::limits`; its hellos carry them. The host
transport refuses, at construction, limits that fail `validate_limits` and a connection
`maximum_frame` below a frame of its own `rpc_bytes` (`frame_header` plus `control_frame_bound`):
peers' leaders send it appends up to that size. A group's window below that size is not refused,
since a frame always goes when nothing is outstanding.

The transport reports a peer's limits per incarnation: before the first admitted frame from a
source incarnation on a connection, on the group's loop, it calls the loop's `on_peer_limits`
with the group and `PeerLimits{source, limits}` from that connection's hello. A new connection
reports again, and a store or forget of the group resets it. The host steps the report into the
group's `Core` (`Driver::peer_limits`), whose leader then sends that member only entries within
both nodes' command and RPC limits and holds back a larger one, which the member takes by install
once a checkpoint covers it (Core's `peer_wire_limits`, M8).

## Evidence

`test/transport/hello_test.cc` (`consensus_transport_hello_*`):

| Case | What it shows | Control |
|---|---|---|
| `codec` | the limits and wire range round-trip; zero or inverted limits and `wire_min` 0 refused; disjoint wire ranges refused as `WireVersionRefused` | `accept-disjoint-wire` |
| `leader` | host 3's hello carries a 64 KiB command limit; host 1 reports it for incarnation 3 before that source's first frame; a leader fed the report commits a 512 KiB entry on 1 and 2 and sends no append carrying it to 3 | `hello-limits-ignored` (`test/transport/rpc_mutants.py`) |
| `version` | a host speaking only wire version 2 never connects to one speaking 1: refusals counted, no link, no frame; a 1.0 host (the defaults, at the floor) links to a peer of 1-2 with `Link::wire` 1 on both ends and no refusal; a 1 MiB `maximum_frame` for 2 MiB `rpc_bytes` refused | `accept-disjoint-wire` |

`test/transport/node_hello_test.cc` checks the bytes field by field and each malformed field;
`DTHL0004`, `DTHL0002` and `DTHL0001` refused as `Unsupported` naming both magics, a 181-byte hello
and each of the 31 reserved flag bits as `HelloRefused`; Peers' `DTHL0002`, `DTHL0004` and a
121-byte hello the same way; `negotiate_wire` over overlapping and disjoint ranges; and the floor
(mutants `accept-longer-hello`, `accept-reserved-flag`, `accept-disjoint-wire`,
`accept-other-version`, `test/transport/mutant_commit.py`). `test/compat_test.cc` checks the knob
by value (`write_version`; mutant `ignore-write-version`), through a leading Core (`core_write_version`:
an entry at knob 1 is RFTM 1 and applies to the membership proposed, limits refused at 1 and
written at 2, a knob below the committed version raised to it; mutant `core-ignores-write-version`)
and a Worker that opens its Core under the knob set before (mutant `worker-drops-write-version`),
`RFTCLOS2`, `RFTCLOS0`, `RFTBCKP4` and `RFTBCKP9` refused as `Unsupported` before their size is read,
RFTM versions 0, 3, 12 and 2^32-1 as `Unsupported` and 2^32 as `Corruption`
(`stored_versions`; mutants `closed-skips-judge`, `checkpoint-skips-judge`, `membership-skips-judge`), and, on a real directory, a store holding
`RFTBTCH3`, `RFTBTCH0`, `RFTINIT3`, `RFTJOIN2` or a batch whose Configuration entry is RFTM 3 refused as `Unsupported` with every file
byte-identical, beside a store of known versions that recovers (`unknown_storage_versions`;
mutant `storage-skips-judge`). A follower handed that entry in an append persists nothing and
throws nothing, where version 1 persists, and the codec refuses its frame by name
(`received_membership_versions`; mutants `core-throws-unknown-membership`,
`codec-passes-unsupported`). `test/worker_test.cc` (`hostile_transfer_frames`) closes the session
on a `Begin` whose descriptor is `RFTSNP03` or holds RFTM 3 and on an `RFTXFR02` frame, each decoder
naming the version by value, with the Worker unfenced and the same `Begin` holding RFTM 1 accepted
(mutant `snapshot-passes-unsupported`). `test/driver_close_test.cc` (`closed_unknown_hard`) recovers
a group the table holds closed over `RFTHARD3`: refused by name, the host's files byte-identical,
and the group still closed after another group's close commits the table and after a restart
(mutant `worker-skips-admit`), and (`closed_unknown_checkpoint`) one closed over a checkpoint whose
bundle is `RFTBCKP4`, the same way (mutant `journal-reopens-before-restore`, the journal pinned
before it restored ahead of the reopen). `test/driver_test.cc` (`write_version_knob`) sets the knob through
the Driver after one group opened and before another: at 1 both refuse limits and write a
learner's entry as RFTM 1, at 2 both write the limits as RFTM 2 (mutants `driver-skips-open-groups`,
`driver-drops-write-version`). `test/transport/links_test.cc` (`version_floor`) refuses each raised
floor and a `wire_max` past `wire_version` at construction (mutant `links-accepts-raised-range`).
`test/lazy_noop_test.cc` (`closed_hard`) flips each byte of
`RFTHARD2`: the version digit is `Unsupported` RFTHARD 3, every other byte `Corruption`, by value.
`fuzz/hello_fuzz.cc` decodes and re-encodes arbitrary hellos, taking `HelloRefused` and
`Unsupported` as outcomes beside `Corruption` (as does `fuzz/fuzz_decoders.cc` case
9). `admission_nodes_test boot` checks the boot, in two orders: a copy's boot refused both ways (node
2's call first and alone, so its dial hears the reason; then node 1's dial held so it lands first:
node 2 hears nothing, node 1's refused dials stop with its call, and the case ends linked), a dial
held in its check across the peer's boot change (the call bound to the refused link ends at once,
the redial links), the admitted boot linking, and a hello naming a newer directory checked after
the fetch (mutant `skip-boot-check`,
`test/transport/admission_mutants.py`).

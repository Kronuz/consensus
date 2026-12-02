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
| 20 | 4 | flags: bit 0, the acceptor refuses the connection (a duplicate lane, or `reason`) |
| 24 | 16 | cluster |
| 40 | 16 | connection id |
| 56 | 16 | boot: this process's start, zero for none (M7) |
| 72 | 8 | directory: the directory version that admitted the boot, 0 before admission |
| 80 | 4 | reason: why a refusing acceptor refused the dialer's boot, the caller's code; 0 otherwise |
| 84 | 8 | `rpc_min`, `rpc_max` (u32 each): the RPC lane's versions, `DTRPnnnn` |
| 92 | 8 | `wire_min`, `wire_max` (u32 each): the host transport's frame versions |
| 100 | 80 | the node's `Limits`, u64 each: voters, command_bytes, log_bytes, log_entries, control_entries, rpc_bytes, rpc_entries, reads, uncommitted_entries, members |

`decode_node_hello` refuses a hello of another size or magic (DTHL0002 included), node 0, an
unknown lane, a reserved flag, a reason without the refusal flag, a zero cluster or connection
id, an empty or inverted version range, an RPC version above 9999, a limit past `size_t`, and
limits that fail `validate_limits` (the one rule a group's own limits pass, so a zero or inverted
limit never reaches a leader). The connection then closes before any frame.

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

- **Wire.** Each end speaks `wire_min` to `wire_max` (this build: 1, `wire_version`). Ranges that
  share no version are refused: `check_node_hello` throws `WireVersionRefused`, naming both
  ranges, and `LinkStats::version_refused` counts it. Nothing crosses that connection.
- **RPC lane.** The lane runs at `min(max_a, max_b)` when that is at least `max(min_a, min_b)`;
  otherwise it is off on that connection and its calls end `protocol_not_supported`, while group
  frames still flow (rpc-lane design T1).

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
| `codec` | the limits and wire range round-trip; zero or inverted limits and `wire_min` 0 refused; disjoint wire ranges refused as `WireVersionRefused` | |
| `leader` | host 3's hello carries a 64 KiB command limit; host 1 reports it for incarnation 3 before that source's first frame; a leader fed the report commits a 512 KiB entry on 1 and 2 and sends no append carrying it to 3 | `hello-limits-ignored` (`test/transport/rpc_mutants.py`) |
| `version` | a host speaking only wire version 2 never connects to one speaking 1: refusals counted, no link, no frame; a 1 MiB `maximum_frame` for 2 MiB `rpc_bytes` refused | |

`test/transport/node_hello_test.cc` checks the bytes field by field and each malformed field;
`fuzz/hello_fuzz.cc` decodes and re-encodes arbitrary hellos (as does `fuzz/fuzz_decoders.cc` case
9). `admission_nodes_test boot` checks the boot, in two orders: a copy's boot refused both ways (node
2's call first and alone, so its dial hears the reason; then node 1's dial held so it lands first:
node 2 hears nothing, node 1's refused dials stop with its call, and the case ends linked), a dial
held in its check across the peer's boot change (the call bound to the refused link ends at once,
the redial links), the admitted boot linking, and a hello naming a newer directory checked after
the fetch (mutant `skip-boot-check`,
`test/transport/admission_mutants.py`).

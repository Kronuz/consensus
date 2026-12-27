# Crossing dials: one link at both ends in every order

Two nodes may dial each other on one lane at once. The hellos settle the crossing before any
frame (host-connection.md, Dial, accept and the tie-break). This note states the rule by which
the crossing settles to at most one link that counts, the same one at both ends, in every order
of dial, accept, adopt, rotation and move, and the change to `Links` that implements it. It
changes host-connection.md rule 3 and the rpc-lane.md Failure row "The peer rotates at the same
moment". It depends on rpc-lane.md D2 (a drained link stops counting at both ends) and D3 (an
acceptor waits for a held link's Drain), which it leaves as they are. The hello's bytes do not
change.

Names: L is the lower node (1), H the higher (2). DL is L's dial to H, DH is H's dial to L. Each
dial has five steps: `c` its connect begins at the dialer (its `Since`, links.h:197); `a` its
accept begins at the acceptor (links.h:298); `o` the dialer's offer sends the hello and sets the
slot's `offered` (links.h:227); `d` the acceptor's adopt decides and replies (links.h:385-403);
`r` the dialer reads the reply (links.h:237-249). `R` is a node's rotating reload
(links.h:156-158): every link it holds stops counting (`rotate`, host_transport_links.h:83-91),
and a link whose handshake began before it stops counting once established
(host_transport_links.h:70-73). A link that stops counting at one end stops at the other once
that end reads its Drain, close_notify or end ("learn").

## The class

The invariant: every connection is decided by one answer, and no end aborts a link the other
started. Today two answers decide H's dial DH:

1. H's adopt of DL decides it first. When DL wins the tie-break (wins, links.h:541-547: the
   lower node's dial wins while H's own hello is out) and DL counts at H, adopt clears H's
   `offered` (links.h:398-399): H has decided DH lost.
2. L's adopt of DH decides it again, later, from L's own state: L refuses while its own dial is
   out or a link counts there, and accepts otherwise (links.h:385, wins).
3. When the two disagree, H's offer finds `now.offered != link` on an accepting reply
   (links.h:242), counts it `refused` and aborts the connection (links.h:259-261). L had already
   started the link (links.h:403-406), so L's link ends `failed`.

They disagree whenever DL stops counting at L, or never started there, between H's adopt of DL
and L's adopt of DH. consensus:ce49055 closed one such order (row 5 below) by keeping H's dial
out when DL moves at once at H. The review's F1 and F2 are two more (rows 6 and 7), and the
model below finds four others (rows 8, 9, 10, 13). Row 13 is a new site: L has already accepted
DH, then rotates and dials DL, which H accepts while it has not yet read L's accept of DH.

## Every order

Rows 1-14 are the model's named orders (model.py `ROWS`). "Now" is consensus:ce49055. "D1" is
the proposal below. "None" means no link counts at either end once every learn has arrived: the
rotation's replacement dial, or the redial of a lane that has calls waiting, comes next, as
make-before-break expects (rpc-lane.md, Rotation).

| Order | What each end decides now | Outcome now | Under D1 | Shown by |
|---|---|---|---|---|
| 1. DL completes, then DH dials | H accepts DL (no dial out). DH's offer finds DL and gives up (links.h:220) | DL at both | same | `links_test dial` |
| 2. DH completes before DL's hello | L accepts DH (no dial out). DL's offer finds DH and gives up | DH at both | same (L is lower: no wait) | model row 2 |
| 3. Crossed: both hellos out, L answers DH first | H accepts DL, since the lower dial wins, and clears its dial. L refuses DH because its own dial is out | DL at both; refused 1 and 1 | H holds its answer to DL until L's refusal of DH arrives, then accepts: DL at both, the same counts, about half a round trip later | `links_test simultaneous` (unchanged values), `crossed_rotation` counts row (the answer waits) |
| 4. Crossed: L reads H's accept of DL, then answers DH | L refuses DH (DL counts there, rule 2) | DL at both | cannot occur (H answers DL only after DH's answer): row 3 | model |
| 5. Crossed: DL's accept began at H before H's rotation (moves at once there) | H accepts DL and keeps its dial out (links.h:398). DL closes, and L, holding nothing, accepts DH. H takes it | DH at both. At consensus:c3d8383 (before the fix) H aborts DH and L's link fails | same: a link that would move at once is answered at once | `crossed_rotation` moved row: 261227-105739-415214 passes, 261227-105737-ccc750 fails without the fix |
| 6. F1: crossed; H accepts DL, then rotates and moves it | H cleared its dial at its adopt. L learns DL closed and accepts DH. H drops the accept and aborts it | defect: L failed 1 | H's answer to DL waits. A rotation during the wait makes DL move at once, so H answers at once and keeps its dial (row 5): DH links at both and moves at once at H. None, nothing failed | `links_test crossed_after_adopt` (fails at links.h before D1, as the review's probe `review_after_adopt` did) |
| 7. F2: L rotates after DL's connect began, and DL moves at once at L | H accepts DL (it counts at H) and clears its dial. L takes DL, moves it, then accepts DH. H aborts DH | defect: L failed 1 | H waits. L refuses DH (DL is out). H accepts DL. L takes it, and it moves at once. None, nothing failed | `links_test crossed_lower_moved` (fails at links.h before D1, as the probe `review_lower_moved` did) |
| 8. L rotates after reading H's accept of DL, before answering DH | as row 7 | defect | cannot occur: row 7 | model |
| 9. DL stops counting at L without a rotation (lane_idle, `drain()`, a failure) before L answers DH | as row 7 | defect | cannot occur: row 7 | model (`stops` pass) |
| 10. L's offer of DL fails (its deadline) before it reads H's accept | L holds nothing and accepts DH. H cleared its dial and aborts DH | defect | H waits. L's lost dial leaves L nothing out, so L accepts DH. H takes DH, and DL meets it as a crossed dial (refused at once, D3) or is already aborted. DH at both | `links_test crossed_lost_dial` (fails at links.h before D1); model (`stops` pass) |
| 11. H rotates before DL's accept began | as row 3 (DL counts at H) | DL at both | as row 3 | model |
| 12. H rotates a held link and redials (make-before-break) | DH meets L's held link, which still counts at L. D3 waits for H's Drain, then L accepts | DH at both | same | `rotate_test calls`, `handshake` |
| 13. L accepts DH. Before H reads that accept, L rotates, moves DH and dials DL | H accepts DL while its own dial is unanswered and clears it. Then H drops L's accept of DH and aborts it, along with any calls L started on it | defect: L failed 1 | H's answer to DL waits for DH's answer and H takes DH. DL meets DH counting at H, made after DL's accept began, so it is refused at once (D3). DH stops counting when L's Drain arrives, and L redials. None, nothing failed | `links_test replaced_crossing` (L's move is `supersede`, its close sent after both dials end; before D1: refused 0 and 1, failed 1 and 0) |
| 14. Both ends rotate a held link and both dial replacements | as row 3, once the old link stops counting at both | DL at both | as row 3 | model (`held` pass), `rotate_test stream-both` |
| 15. As row 7, at a node of two loops: the accepting loop of H has applied H's reload and the lane's owner has not | the owner reads DL (rotation 1) against its own 0 as moved at once and answers at once with its dial out; the link counts at the owner, so the offer's guard aborts L's accept of DH: defect, H failed 1 | defect: H failed 1 | as row 7: DL counts at H, which waits for DH's answer | `links_test crossed_split_links`, model row 15 (mutant `equal-counts`) |

## The model

The design's model enumerates every
interleaving of the ten steps of DL and DH. The interleavings include at most one rotation per
node, every learn, and the waits (D3, and each rule's own). The `stops` pass adds one non-rotation
stop or one dialer-side loss. The `held` pass starts with a link that counts at both ends, which
the dials replace. At each final state the model checks that no end aborted a link the other
started, that no wait ran out with nothing else left to happen, and that both ends count the same
link, at most one. Job 261227-120043-e66ca6 (at consensus:ce49055) gave the violating orders out
of all orders for each rule:

- main (consensus:c3d8383): 6173 of 42463 (rotations), 33545 of 290992 (stops), 12839 of 86123 (held), 245002 of 1741722 (held and stops).
- now (consensus:ce49055): 4776 of 42531, 28364 of 291732, 10853 of 86172, 192354 of 1745625.
- A (now, plus the dialer-side rule at links.h:242): 65 of 41163, 241 of 287218, 134 of 82020, 1897 of 1697905, each a wait that runs out (the model's example is row 13).
- B (now, plus a hello flag): 1500 of 42531, 15450 of 290052, 3135 of 86172, 72439 of 1740760, each an abort (its examples are rows 13 and 10).
- C (A, and adopt never clears `offered`): the same counts as A.
- E (H answers second, without the exemption for links that move at once): 0 in every pass.
- E2, which is D1: 0 of 26673, 0 of 181859, 0 of 50306, 0 of 1071378.
- E2 with `RA` (below): 0 of 1244123, 12408914, 1364614 and 64441888.

`test/transport/crossing_dials_model.py` (ctest `consensus_transport_crossing_dials_model`)
keeps E2, as `answer-second`, and one mutant, `clears-offered` (an accepting adopt clears
`offered`), which aborts in every pass (row 5 is one such order). It also counts as an abort an
accepting reply read while a link counts at the dialer (D1's guard), and checks each row's
outcome under D1 against the table.

A node with several loops applies a rotating reload to each in turn (`HostTransport::reload` posts
it), so the loop that accepts a dial may hold a higher rotation than the loop that owns the lane.
`RA n` is the reload applied at the accepting loop alone, ahead of `R n` at the owner; a link is
moved at its owner only when its rotation is lower than the owner's, as `HostTransport` reads it
(row 15). The mutant `equal-counts` reads a link as moved when its rotation differs: it aborts in
every pass, and `links_test crossed_split_links` runs the same order.

Its limits: one process per node, so the boot-lapse rows of host-connection.md are not modeled.
It has one lane and no third dial. `c` is not gated, which gives a superset of connect's orders
(links.h:193). A learn is never slower than the hello deadline, so a wait that runs out means a
wait cycle (the slow-network case is under D2). The rows' outcomes for every rule print first in
its log.

## Decisions

**D1. The higher node answers second.** H holds its answer to a crossing dial from L until H's
own dial has its answer. Precisely: while H's own dial's hello is out (`offered`), the peer is the
lower node, the incoming connection counts here (its `Since` rotation equals `rotations_`), and
`offered` is not `lapsed`, adopt waits on the slot's `changed`. The wait ends when `offered`
clears, which happens only when its own offer ends: an answer read, a failure, or the deadline.
Then the tie-break runs as now, with no dial out. Adopt never clears `offered`. Each connection is
then decided by its acceptor's answer alone, and the dialer takes that answer as it is. The
`now.offered != link` arm of links.h:242 can no longer occur and is removed. The abort that F1,
F2 and rows 9, 10 and 13 reach is gone by construction, not by a timing argument. One guard
stays in its place: an accepting reply read while a link counts here is refused. Outside the
boot rows no order reaches it (the model counts it as an abort and finds none); in the boot
row where a newcomer of another boot wins over this host's offered dial (D3), it is how that
dial gives up when its own check of the peer admits it again. Without it the dial would take
the lane from the newcomer, whose link would stop counting here only.

Why it holds: L, the lower node, never waits on H in a crossing. Its own dial being out is enough
for it to refuse DH. So L answers DH from a state H's answer cannot have changed. H answers DL
from a state where its own dial is already decided. No order lets two answers decide one
connection.

Code (links.h, about +10 and -7 lines):

1. adopt, :395-399: delete the clearing of `offered` and its comment.
2. await_superseded, :593-607: add the clause above as a second reason to wait, on the same
   `changed` list and deadline. wins (item 3) tells a dial still out at the deadline.
3. wins, :546: a lower node's dial wins over this host's offered one only when the incoming link
   would move at once. An offered dial still out after the wait, which happens only at its
   deadline, refuses a counting crossing dial.
4. offer, :245 and :257-258: wake `changed` when `offered` clears. :242 becomes
   `link->remote.refused || find(peer, lane)`, the guard above.
5. reload, :156-165: on a rotating reload, wake each slot's `changed`, so a waiting accept that
   now moves at once is answered at once (row 6).

Cost on the wire: none. No byte, field, flag or frame changes, and the hello order on each
connection (dialer first) stays. Rounds: only in a crossing, where L's dial completes one hello
transit later (H's answer follows L's refusal of DH). I have not measured this. L's own
`check_boot` of DH can lengthen H's wait (it may fetch the directory), within the same
handshake deadline that bounds every hello. Outside a crossing nothing waits.

Lost:

- A, the dialer-side rule at links.h:242: take an accepting reply once this host holds no
  counting link, waiting on `changed` as D3 does. It is about the same number of lines and does
  not change the wire. It fixes rows 6-10, but in row 13 the link H holds (DL) is the one L
  counts. The wait then runs to its deadline and aborts DH, with L's calls on it: 65 rotation
  orders. Telling row 13 from row 7 needs a fact only L has.
- C, which is A with no clearing at adopt: the same coverage as A.
- B, a hello change. The acceptor's reply sets flags bit 1 (offset 20, hello.md Bytes) when its
  accept withdrew its own crossing dial, and the dialer that reads it refuses the peer's dials
  whose accept began before that. It adds no bytes, but bit 1 is reserved and refused by every
  build that lacks it (hello.md:31, :45). It is a wire change, so the decision would be the
  owner's. It adds about 20 lines (codec, slot state, adopt, hello.md, a fuzz case). It still
  aborts in row 10, where L never reads the flag, and in row 13: 1500 rotation orders.
- E, the same as D1 but with no exemption for a link that moves at once. It is also correct in
  every order, but in row 5 L refuses DH (its own dial is out), and H's calls wait for a fresh
  dial instead of the dial already in flight. crossed_rotation's moved row would change. D1
  costs two more lines (items 3 and 5) to keep row 5 as consensus:ce49055 has it.
- The lower node refusing every crossed dial: hunt-rotate-stream-both's ruling already rejected
  it. Row 5 becomes a refusal and a 200 ms redial.
- A graceful close instead of the abort at :242: L's link ends `closed`, not `failed`, but the
  calls L started on it (row 13) are lost, and two answers still decide one connection.

**D2. At the deadline, H refuses.** If H's own dial is still unanswered when the wait reaches the
hello deadline (a stalled connection, or L's `check_boot` running long), H refuses DL. Accepting
it would leave H's dial able to link too, which is two links that count at H. Refusing ends it
with no link and the lane's redial, the outcome of any refused dial (host-connection.md rule 4).
It counts `LinkStats::refused`, so no new counter is added.

**D3. The boot rows stay as they are.** A held or offered link whose boot `check_boot` now
refuses (`lapsed`, links.h:375-377) is not waited for. The newcomer wins as the boot table says
(host-connection.md, A held link of another boot). The wait covers only a dial of the same
process, so the `boot_*` cases keep their values, and `boot_crossed` gains the row the guard
covers (c refused at B's accept, admitted again by the time node 1's own check of it returns).

## Contracts

- `Links`' API, `LinkStats` and `LinkOptions` are unchanged, as are DTHL0003's 180 bytes and
  flags.
- Observable: in a crossing, the higher node's reply to the lower node's hello comes after the
  higher node has read its own dial's answer. A connection's dialer never aborts a connection
  its acceptor accepted, except when its own `reserve` fails (the peer was removed, or this host
  is stopping), as now, or a newcomer of another boot took the lane while its hello was out
  (D3).
- host-connection.md rule 3 is replaced: "When its own dial's hello is out, the lower node refuses
  the higher one's dial. The higher node answers the lower one's dial once its own dial has its
  answer (at its deadline it refuses), unless that link would move at once (rpc-lane.md,
  Rotation), which it answers at once while its own dial stays out. Each connection is decided
  by its acceptor's answer alone." This also answers the review's F5: the sentence "Both ends
  reach the same answer from the same two facts" goes.

## Checks

- A1 (this note): `grep -c "^| Order |" docs/design/crossing-dials.md` is 1 (the table).
- The model: `python3 test/transport/crossing_dials_model.py` exits 0, a ctest;
  `clears-offered` exits 1 with a FAIL line, a `--fails-without` job.
- links_test, each case in values: each dial's outcome, `established`, `refused` and failed links
  at both ends, and `same_link` where a link remains:
  - `crossed_rotation` moved row, unchanged.
  - `crossed_rotation` counts row: node 2's answer to node 1's dial does not come while node 1's
    check of node 2's dial holds. After the release, node 1's dial links and node 2's is
    refused: established 1 and 1, refused 1 and 1, failed 0 and 0.
  - `crossed_after_adopt` (row 6): the review probe, rotating node 2 once node 1's hello is at
    node 2 rather than after its answer. Failed 0 and 0.
  - `crossed_lower_moved` (row 7): node 2's dial refused, node 1's linked at both ends, failed 0
    and 0.
  - `crossed_lost_dial` (row 10): node 1's dial lost, node 2's linked at both ends: refused 0
    and 1, failed 0 and 0.
  - `replaced_crossing` (row 13): node 1's replacement refused, node 2's dial linked at both
    ends, refused 1 and 1, failed 0 and 0.
  - `simultaneous`, `boot_*`, unchanged; `boot_crossed`'s new row for the guard.
- Fails without: the four new cases and the counts row at a mutant with links.h at
  consensus:4116748; `boot_crossed` at a mutant without the guard.
- The suite, `rotate_test stream-both`, and CI's ASan and TSan legs.

## Open questions

- Q1 (owner): none on the wire, since D1 changes no byte. Choose B instead only to keep H's
  answer immediate in a crossing, at the cost of a wire change and rows 10 and 13 left open. I
  recommend D1.
- Q2 (lead): answered: the model is committed as `test/transport/crossing_dials_model.py`,
  with its implemented rule and one mutant.

## First buildable steps

1. links.h items 1-5, with the host-connection.md rule 3 text above and the rpc-lane.md Failure
   row ("The peer rotates at the same moment": the crossed dials settle by rule 3, no end aborts
   a link the other started, `links_test crossed_*`).
2. links_test: the four cases and the counts row as in Checks, the mutants as `--fails-without`.
3. The model, committed as `test/transport/crossing_dials_model.py`, with its mutant job.

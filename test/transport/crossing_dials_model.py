#!/usr/bin/env python3
"""Exhaustive model of two crossing dials on one lane (docs/design/crossing-dials.md, D1).

Nodes L (1) and H (2); L dials DL, H dials DH. Each dial: c (connect begins: the dialer's
Since), a (the acceptor's accept begins: its Since and `began`), o (offer: the hello out, or
abandoned when a link counts or a dial is out, links.h offer), d (adopt: the waits, the
tie-break, the reply, links.h adopt), r (the dialer reads the reply). Optional: one rotating
reload per node (R: every link established there with a lower rotation stops counting, and a link
whose handshake began before it stops counting at its establishment; RA: the reload applied at the
loop that accepts, ahead of R at the node's owning loop, as HostTransport::reload posts them), learn (the peer's close_notify, Drain or
end reaches the other end), and in the `stops` pass one drop (a non-rotation stop: lane_idle,
drain(), a failure) or one lose (the dialer's own offer fails before it reads the reply). A wait
blocks until enabled; it times out only when nothing else can happen (a learn is never slower
than the hello deadline).

Rules: answer-second, what links.h implements (D1): the higher node answers a lower node's
counting hello only once its own dial's answer is read, a link that would move at once is
answered at once, and adopt never clears `offered`. clears-offered, its mutant: the same, but
an accepting adopt clears this host's `offered`. equal-counts, its other mutant: the same as
answer-second, but an accept counts only when its rotation equals the owning loop's (links.h at
498a047), not when it is not lower.
The `held` pass starts with Y0, a link of the lane that counts at both ends (a rotation's old link).
Check, at every final state: no end aborts a link the other started (`abort`), no wait times
out (`stall`), and both ends count the same link, at most one; under answer-second, each of the
note's rows ends as its table says.
Usage: crossing_dials_model.py [answer-second|clears-offered|equal-counts]; exit 1, with a FAIL line, when
the rule violates the check.
"""

import sys

L, H = 1, 2
DIALER = {"DL": L, "DH": H, "Y0": L}
ACCEPTOR = {"DL": H, "DH": L, "Y0": H}
CLEARS = {"answer-second": False, "clears-offered": True, "equal-counts": False}  # whether an accepting adopt clears `offered`
EQUAL = {"answer-second": False, "clears-offered": False, "equal-counts": True}  # whether an accept counts only at an equal rotation


def fresh(y0=False):
    s = {
        "pc": {"DL": 0, "DH": 0}, "sd": {}, "sa": {}, "ba": {}, "rot": {L: 0, H: 0}, "rotA": {L: 0, H: 0}, "erot": {},
        "off": {L: None, H: None}, "est": {}, "reply": {}, "usedR": {L: False, H: False},
        "drop": False, "lose": False, "defect": None, "clock": 0,
    }
    if y0:
        s["est"] = {(L, "Y0"): (True, 0, False), (H, "Y0"): (True, 0, False)}
        s["erot"] = {(L, "Y0"): 0, (H, "Y0"): 0}
        s["clock"] = 1
    return s


def key(s):
    return (tuple(sorted(s["pc"].items())), tuple(sorted(s["sd"].items())), tuple(sorted(s["sa"].items())),
            tuple(sorted(s["ba"].items())), tuple(sorted(s["rot"].items())), tuple(sorted(s["rotA"].items())), tuple(sorted(s["erot"].items())),
            tuple(sorted((k, str(v)) for k, v in s["off"].items())),
            tuple(sorted(s["est"].items())), tuple(sorted(s["reply"].items())), tuple(sorted(s["usedR"].items())),
            s["drop"], s["lose"], s["defect"], s["clock"])


def copy(s):
    t = dict(s)
    for k in ("pc", "sd", "sa", "ba", "rot", "rotA", "erot", "off", "est", "reply", "usedR"):
        t[k] = dict(s[k])
    return t


def other(n):
    return H if n == L else L


def held(s, n):
    for (m, x), (counts, at, ended) in s["est"].items():
        if m == n and counts and not ended:
            return x, at
    return None


def tick(s):
    s["clock"] += 1
    return s["clock"]


def step(s, ev, rule, timeout=False):
    """The state after `ev`, or None when it is not enabled (a wait blocks it)."""
    kind, *args = ev
    if kind == "c":
        (x,) = args
        if s["pc"][x] != 0:
            return None
        t = copy(s); t["pc"][x] = 1; t["sd"][x] = s["rot"][DIALER[x]]
        return t
    if kind == "a":
        (x,) = args
        if s["pc"][x] != 1:
            return None
        t = copy(s); t["pc"][x] = 2; t["sa"][x] = s["rotA"][ACCEPTOR[x]]; t["ba"][x] = tick(t)
        return t
    if kind == "o":
        (x,) = args
        n = DIALER[x]
        if s["pc"][x] != 2:
            return None
        t = copy(s)
        if held(s, n) or s["off"][n] is not None:
            t["pc"][x] = "ab"  # a link or a dial exists: the connection is released quietly
        else:
            t["off"][n] = x; t["pc"][x] = 3
        return t
    if kind == "d":
        (x,) = args
        m, n = ACCEPTOR[x], DIALER[x]
        if s["pc"][x] != 3:
            return None
        counts = s["sa"][x] == s["rot"][m] if EQUAL[rule] else s["sa"][x] >= s["rot"][m]
        if s["off"][m] is not None and n < m and counts:
            if not timeout:
                return None  # D1: the higher node's own dial is answered first
            t = copy(s); t["reply"][x] = "ref"; t["pc"][x] = 4; t["defect"] = "stall"
            return t  # D2, its deadline: refused (in a final state only, so a wait cycle)
        h = held(s, m)
        if h and h[1] < s["ba"][x] and not timeout:
            return None  # D3: a held link made before this accept began is waited for
        t = copy(s)
        if h is None and (s["off"][m] is None or n < m):
            if s["off"][m] is not None and CLEARS[rule]:
                t["off"][m] = None
            t["est"][(m, x)] = (s["sa"][x] >= s["rot"][m], tick(t), False); t["erot"][(m, x)] = s["sa"][x]; t["reply"][x] = "acc"
        else:
            t["reply"][x] = "ref"
        t["pc"][x] = 4
        return t
    if kind == "r":
        (x,) = args
        n, m = DIALER[x], ACCEPTOR[x]
        if s["pc"][x] != 4:
            return None
        t = copy(s); t["pc"][x] = 5
        if s["off"][n] == x:
            t["off"][n] = None
        if s["reply"][x] == "ref":
            return t
        if s["off"][n] != x or held(s, n):
            t["defect"] = "abort"  # an accepting reply to a dial this end no longer offers, or one taken while a link counts
            c, at, _ = s["est"][(m, x)]
            t["est"][(m, x)] = (False, at, True)
            return t
        t["est"][(n, x)] = (s["sd"][x] == s["rot"][n], tick(t), False); t["erot"][(n, x)] = s["sd"][x]
        return t
    if kind == "R":
        (n,) = args
        if s["usedR"][n]:
            return None
        t = copy(s); t["usedR"][n] = True; t["rot"][n] += 1; t["rotA"][n] = t["rot"][n]
        for (m, x), (c, at, e) in s["est"].items():
            if m == n and c and not e and s["erot"][(m, x)] < t["rot"][n]:
                t["est"][(m, x)] = (False, at, e)  # rotate(): a link of a lower rotation stops counting at once
        return t
    if kind == "RA":
        (n,) = args
        if s["usedR"][n] or s["rotA"][n] != s["rot"][n]:
            return None
        t = copy(s); t["rotA"][n] += 1
        return t
    if kind == "learn":
        x, m = args
        e = s["est"].get((m, x)); o = s["est"].get((other(m), x))
        if not e or not o or not e[0] or e[2] or o[0]:
            return None
        t = copy(s); t["est"][(m, x)] = (False, e[1], e[2])
        return t
    if kind == "drop":
        x, m = args
        e = s["est"].get((m, x))
        if s["drop"] or s["lose"] or not e or not e[0] or e[2]:
            return None
        t = copy(s); t["drop"] = True; t["est"][(m, x)] = (False, e[1], e[2])
        return t
    if kind == "lose":
        (x,) = args
        n, m = DIALER[x], ACCEPTOR[x]
        if s["drop"] or s["lose"] or s["pc"][x] not in (3, 4):
            return None
        t = copy(s); t["lose"] = True; t["pc"][x] = "lost"
        if s["off"][n] == x:
            t["off"][n] = None
        if (m, x) in s["est"]:
            t["est"][(n, x)] = (False, tick(t), True)  # its abort reaches the acceptor as a learn
        return t
    raise ValueError(ev)


def events(stops):
    evs = [(k, x) for x in ("DL", "DH") for k in "cador"] + [("R", L), ("R", H), ("RA", L), ("RA", H)]
    evs += [("learn", x, m) for x in ("DL", "DH", "Y0") for m in (L, H)]
    if stops:
        evs += [("drop", x, m) for x in ("DL", "DH", "Y0") for m in (L, H)] + [("lose", x) for x in ("DL", "DH")]
    return evs


def outcome(s):
    cnt = {n: sorted(x for (m, x), (c, at, e) in s["est"].items() if m == n and c and not e) for n in (L, H)}
    linked = sorted(x for x in ("DL", "DH", "Y0") if (L, x) in s["est"] and (H, x) in s["est"] and not s["est"][(ACCEPTOR[x], x)][2])
    ok = s["defect"] is None and cnt[L] == cnt[H] and len(cnt[L]) <= 1
    what = s["defect"] or ("+".join(cnt[L]) or "none" if cnt[L] == cnt[H] else f"L {cnt[L]} H {cnt[H]}")
    return ok, what, "+".join(linked) or "-"


def explore(rule, stops, y0=False):
    evs = events(stops)
    memo = {}

    def go(s):
        k = key(s)
        if k in memo:
            return memo[k]
        total = bad = 0; example = None; outs = {}
        nexts = [(ev, t) for ev in evs if (t := step(s, ev, rule)) is not None]
        if not nexts:
            nexts = [(ev + ("timeout",), t) for ev in evs if ev[0] in "dr" and (t := step(s, ev, rule, True)) is not None]
        if not nexts:
            ok, what, _ = outcome(s)
            r = (1, 0 if ok else 1, None if ok else [], {what: 1})
            memo[k] = r
            return r
        for ev, t in nexts:
            tt, bb, ex, oo = go(t)
            total += tt; bad += bb
            if ex is not None and example is None:
                example = [ev] + ex
            for w, c in oo.items():
                outs[w] = outs.get(w, 0) + c
        memo[k] = (total, bad, example, outs)
        return memo[k]

    total, bad, example, outs = go(fresh(y0))
    return total, bad, example, outs, len(memo)


def show(ev):
    kind, *a = ev
    a = [("L" if v == L else "H") if v in (L, H) else v for v in a]
    return " ".join([kind] + [str(v) for v in a])


# The note's rows: each an order (deferred events run once enabled, learns at the end), and what
# both ends count under answer-second after every learn, with the dials established at both ends.
ROWS = {
    "1 sequential": ("c DL, a DL, o DL, d DL, r DL, c DH, a DH, o DH", "DL", "DL"),
    "2 H's dial first": ("c DH, a DH, o DH, c DL, a DL, d DH, o DL, r DH", "DH", "DH"),
    "3 crossed, L answers first": ("c DL, a DL, c DH, a DH, o DL, o DH, d DL, d DH, r DL, r DH", "DL", "DL"),
    "4 crossed, L reads H's reply first": ("c DL, a DL, c DH, a DH, o DL, o DH, d DL, r DL, d DH, r DH", "DL", "DL"),
    "5 DL moves at once at H": ("c DL, a DL, R H, c DH, a DH, o DH, o DL, d DL, r DL, learn DL L, d DH, r DH", "DH", "DH+DL"),
    "6 F1: H rotates after its adopt": ("c DL, a DL, c DH, a DH, o DH, o DL, d DL, r DL, R H, learn DL L, d DH, r DH", "none", "DH+DL"),
    "7 F2: DL moves at once at L": ("c DL, a DL, R L, c DH, a DH, o DH, o DL, d DL, r DL, d DH, r DH, learn DL H", "none", "DL"),
    "8 L rotates after reading H's reply": ("c DL, a DL, c DH, a DH, o DH, o DL, d DL, r DL, R L, d DH, r DH, learn DL H", "none", "DL"),
    "9 DL stops at L, no rotation": ("c DL, a DL, c DH, a DH, o DH, o DL, d DL, r DL, drop DL L, d DH, r DH, learn DL H", "none", "DL"),
    "10 DL lost at L before H's reply": ("c DL, a DL, c DH, a DH, o DH, o DL, d DL, lose DL, d DH, r DH, learn DL H", "DH", "DH"),
    "11 H rotates before DL's accept": ("R H, c DL, a DL, c DH, a DH, o DL, o DH, d DL, d DH, r DL, r DH", "DL", "DL"),
    "12 rotation at H, then H redials": ("c DL, a DL, o DL, d DL, r DL, R H, c DH, a DH, o DH, d DH, learn DL L, r DH", "DH", "DH+DL"),
    "13 L's replacement crosses H's answered dial": ("c DH, a DH, o DH, d DH, R L, c DL, a DL, o DL, d DL, r DL, r DH", "none", "DH"),
    "14 both rotate, both replace Y0": ("Y0, R L, R H, c DL, a DL, c DH, a DH, o DL, o DH, d DL, d DH, r DL, r DH", "DL", "DL+Y0"),
    "15 R1: DL's accept at H's loop that rotated, H's owner not yet": ("RA H, c DL, a DL, R L, c DH, a DH, o DH, o DL, d DL, r DL, d DH, r DH, learn DL H", "none", "DL"),
}


def parse(row):
    evs = []
    for part in row.split(", "):
        kind, *a = part.split()
        a = [L if v == "L" else H if v == "H" else v for v in a]
        evs.append((kind, *a))
    return evs


def run_row(rule, evs):
    s = fresh(evs[0] == ("Y0",)); pending = []
    evs = evs[1:] if evs[0] == ("Y0",) else evs
    for ev in evs + [("learn", x, m) for x in ("DL", "DH", "Y0") for m in (L, H)] * 2:
        pending.append(ev)
        progressed = True
        while progressed:
            progressed = False
            for p in list(pending):
                t = step(s, p, rule)
                if t is not None:
                    s = t; pending.remove(p); progressed = True
                    break
    for p in pending:
        if p[0] in "dr" and (t := step(s, p, rule, True)) is not None:
            s = t
    return outcome(s)


def main():
    rule = sys.argv[1] if len(sys.argv) > 1 else "answer-second"
    if rule not in CLEARS:
        print(f"usage: crossing_dials_model.py [{'|'.join(CLEARS)}]")
        return 2
    failed = False
    print(f"rows under {rule} (outcome: what both ends count after every learn; linked: dials established at both ends)")
    for name, (row, want, want_linked) in ROWS.items():
        ok, what, linked = run_row(rule, parse(row))
        expected = rule != "answer-second" or (what, linked) == (want, want_linked)
        print(f"  {name}: {'ok' if ok else 'BAD'} {what} [{linked}]" + ("" if expected else f", the note says {want} [{want_linked}]"))
        failed |= not ok or not expected
    for name, stops, y0 in (("rotations", False, False), ("stops", True, False), ("held", False, True), ("held+stops", True, True)):
        total, bad, example, outs, states = explore(rule, stops, y0)
        print(f"{name} {rule}: {bad} of {total} orders violate ({states} states); "
              + ", ".join(f"{w} {c}" for w, c in sorted(outs.items())))
        if example:
            print("  e.g. " + ", ".join(show(e) for e in example))
        failed |= bool(bad)
    print(f"FAIL: {rule} violates the check" if failed else f"{rule} holds in every order")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())

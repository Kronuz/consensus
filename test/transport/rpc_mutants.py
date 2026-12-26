#!/usr/bin/env python3
"""Writes a mutant of the RPC lane: a commit on top of REF whose only change is one seeded fault, on
no branch: one of the model's eight in rpc.h, whose rpc test case of the same name must fail, or
one of the lane on Bulk's, whose rpc_host_test case it names must fail
(docs/mechanisms/rpc-lane.md), run at it with `campaign job submit --fails-without --commit SHA`.

    test/transport/rpc_mutants.py REF NAME     prints the mutant commit's sha
    test/transport/rpc_mutants.py --list        names every mutant

Each edit is (search, replace) in rpc.h, or (file, search, replace), applied in order; each search
must occur exactly once."""
import os
import subprocess
import sys
import tempfile

PATH = "include/consensus/transport/rpc.h"
HOST = "include/consensus/transport/host_transport.h"
LINKS = "include/consensus/transport/links.h"
MUTANTS = {
    # frames for a call no longer live close the lane (DTFT0001's rule); also the never-drain
    # mutant of rpc_host_test stop-drain (F18)
    "forget-is-violation": [("\t\t\t++late_; // rule 9: a retired id\n\t\t\treturn;",
                             "\t\t\tthrow ProtocolError(\"late\");")],
    # the first window is what was asked, not what the pool holds
    "grant-without-reserve": [(".window = c.in.limit,", ".window = c.in.window,")],
    # a close ends calls but keeps their bytes
    "no-release-on-close": [("\t\tif (c.in.held)\n\t\t\tc.in.pool->release(c.in.held);",
                             "\t\tif (c.in.held && status.outcome != Outcome::connection_aborted)\n\t\t\tc.in.pool->release(c.in.held);")],
    # credit only in the Call: a body past one window never finishes
    "no-regrant": [("\t\tif (from + held > in.limit) {", "\t\tif (false) {")],
    # credit renewed on arrival, not on consumption
    "grant-on-receive": [("\t\t\tin.received += n;\n", "\t\t\tin.received += n;\n\t\t\tregrant(c, in.received);\n")],
    # the consumed bytes go back to the pool, and the regrant takes from it in a second step
    "split-release": [("\t\tconst std::size_t held = in.pool->renew(in.held, wanted);",
                       "\t\tin.pool->release(in.held);\n\t\tconst std::size_t held = in.pool->renew(0, wanted);")],
    # the caller keeps calling after a Drain
    "drain-ignored": [("\t\tpeer_drained_ = true;\n", ""), ("\t\tnot_processed(id);\n\t}", "\t}")],
    # ids allocated when a call is made, not when its Call is queued
    "id-at-call": [("\t\t\tc.called = true;\n\t\t\tallocate(c, h);", "\t\t\tc.called = true;"),
                   ("\t\tc.method = method;\n", "\t\tc.method = method;\n\t\tallocate(c, h);\n")],
    # group-full: lane frames wait while the groups' data holds the credit (one credit for both)
    "rpc-shared-credit": [("include/consensus/transport/host_transport_send.h", "rpc::Lane *calls = lane.link->lane == LinkLane::Bulk ? rpc_lane(k, *lane.link) : nullptr;",
                           "rpc::Lane *calls = lane.link->lane == LinkLane::Bulk && stats.uncredited + rpc::chunk_bytes + frame_header <= options_.window ? rpc_lane(k, *lane.link) : nullptr;")],
    # stream: a body goes in chunks that ignore the peer's credit
    "rpc-past-credit": [("\t\treturn std::min<std::uint64_t>(chunk_bytes, o.limit - o.sent);",
                         "\t\treturn chunk_bytes;")],
    # late-deadline (T7): a deadline found late ends the call, as if the loop had run
    "late-deadline": [("\t\t\tif (c.deadline <= now && options_.late && !c.extended)", "\t\t\tif (false)")],
    # hello_test version (review F3): the constructor takes a frame bound below the lane's frame
    "lane-frame-unchecked": [("include/consensus/transport/host_transport_hosting.h", "if (options_.links.rpc_max && options_.links.connection.maximum_frame < rpc::frame_bytes)",
                              "if (false)")],
    # rpc_host_test local-throw (review F7): a throw from this end's handler closes the connection
    "local-throw-closes": [("\t\t} catch (...) {\n\t\t\t++failed_;\n\t\t\tpools_.serving.release(held);",
                            "\t\t} catch (const ProtocolError &) {\n\t\t\t++failed_;\n\t\t\tpools_.serving.release(held);"),
                           ("\t\ttry {\n\t\t\tf();\n\t\t\treturn true;\n\t\t} catch (const std::exception &e) {\n\t\t\tfail(h, e.what());\n\t\t} catch (...) {",
                            "\t\ttry {\n\t\t\tf();\n\t\t\treturn true;\n\t\t} catch (const ProtocolError &e) {\n\t\t\tfail(h, e.what());\n\t\t} catch (const std::bad_alloc &) {")],
    # queue-cap, rpc_host_test stalled-peer (A3): no per-connection cap on queued frames
    "rpc-no-queue-cap": [("\t\treturn !(queued_ + reserved_) || queued_ + reserved_ + size <= options_.queue_bytes;",
                          "\t\treturn true;")],
    # reenter (N3, under ASan): a close() inside a callback runs at once
    "close-reenters": [("\t\tif (depth_) {\n\t\t\tclose_wanted_ = true;", "\t\tif (false) {\n\t\t\tclose_wanted_ = true;")],
    # unread-queue (N1): refusals pile up unsent without bound
    "refusals-unbounded": [("\t\t\tif (refusals_ > options_.serving)", "\t\t\tif (false)")],
    # unread-small (F1): a served call that ends frees its slot with its Error or Credit unsent
    "small-unbounded": [("\t\tif (Queued *last = c.serving ? unsent(&c) : nullptr) {", "\t\tif (Queued *last = nullptr) {")],
    # overrun (N2): send takes bytes past a known total when they do not end it
    "send-past-total": [("(bytes.size() > o.total - o.sent || end != (o.sent + bytes.size() == o.total))",
                         "end != (o.sent + bytes.size() == o.total)")],
    # hello_test leader: the transport reports default limits, not the ones the peer's hello carried
    "hello-limits-ignored": [("include/consensus/transport/host_transport_receive.h", "here.report(route.group, {route.source, limits});",
                              "here.report(route.group, {route.source, kronuz::consensus::Limits{}});")],
    # rpc_host_test stop-drain: a fetch whose deadline passed after its Call left ends io_error
    "fetch-deadline-io-error": [("include/consensus/transport/host_transport_fetch.h", "\t\tif (status.code == std::uint32_t(rpc::Code::deadline_exceeded))\n\t\t\treturn fetched(k, state, std::make_error_code(errc::timed_out), std::nullopt);\n", "")],
    # rpc_host_test fetch-stall: Bulk on the node's group loop, beside its Control link and groups
    "bulk-on-group-loops": [("include/consensus/transport/host_transport_hosting.h", "\treturn groups_ + kronuz::journal::host_detail::loop(kronuz::journal::host_detail::slot(node), bulk_);",
                             "\treturn loop_of_node(node);")],
    # rpc_host_test bulk-loops placement: an accepted Bulk connection stays on the node's group loop
    "accept-by-node": [("include/consensus/transport/host_transport_hosting.h", "loop.links->owner = [this](kronuz::consensus::NodeId node, LinkLane lane) { return loops_[loop_of(node, lane)].links.get(); };",
                        "loop.links->owner = [this](kronuz::consensus::NodeId node, LinkLane) { return loops_[loop_of_node(node)].links.get(); };")],
    # rpc_host_test bulk-loops readmitted: remove_node leaves the call table on the aborted Bulk link until it ends
    "remove-table-late": [("include/consensus/transport/host_transport_hosting.h", "\t\t\tclose_tables(it->second);  // now, so a call posted before the aborted links end dials anew\n", "")],
    # rpc_host_test bulk-loops remove-node: remove_node leaves the bulk loop's route, Bulk link and calls
    "remove-control-only": [("include/consensus/transport/host_transport_hosting.h", "\t\tthere.links->unroute(node);\n", "")],
    # rotate_test calls (C6): Bulk rotates by a graceful close at once, as Control (Links::retire)
    "rotate-by-retire": [("include/consensus/transport/host_transport_links.h", "\tif (link.lane == LinkLane::Bulk)\n\t\tif (const auto it = here.rpc.find(link.peer);",
                          "\tif (false)\n\t\tif (const auto it = here.rpc.find(link.peer);")],
    # rotate_test drain-by (C7): the rotation's drain takes the idle drain's deadline
    "rotate-drain-by-ignored": [("include/consensus/transport/host_transport_links.h", "return start_drain(k, link.peer, link, here.rotate_by, true);",
                                 "return start_drain(k, link.peer, link, options_.rpc.drain_deadline, true);")],
    # rotate_test handshake (C4): a link from a handshake begun before the rotate stays
    "rotate-stale-kept": [("include/consensus/transport/host_transport_links.h", "const bool moved = link.rotation < loops_[k].links->rotation();", "const bool moved = false;")],
    # rotate_test control (C5): Control links stay on the old context
    "rotate-skips-control": [("include/consensus/transport/host_transport_links.h", "\tauto &here = loops_[k];\n\tif (link.connection->draining())\n\t\treturn;",
                              "\tauto &here = loops_[k];\n\tif (link.connection->draining() || link.lane == LinkLane::Control)\n\t\treturn;")],
    # rotate_test applied (C8): applied runs once loop 0 ran the reload, not every loop
    "applied-early": [("include/consensus/transport/host_transport_hosting.h", "if (left->fetch_sub(1, std::memory_order_acq_rel) == 1 && *applied)",
                       "if ((left->fetch_sub(1, std::memory_order_acq_rel), k == 0) && *applied)")],
    # groups_test rotate-sender, rotate-receiver (C11): the drained close aborts, its queue lost
    "rotate-drained-abort": [("include/consensus/transport/host_transport_send.h", "\t\t++loops_[k].lane_stats.retired;  // T8: what is queued, then close_notify\n\t\tconnection.close();",
                              "\t\t++loops_[k].lane_stats.retired;  // T8: what is queued, then close_notify\n\t\tconnection.abort();")],
    # rotate_test calls, held-caller, held-server (A1): new calls wait for the old link's end, as
    # break-before-make: a drained link still counts, so no replacement is dialed while it runs
    "queue-behind-drain": [("include/consensus/transport/host_transport_send.h", "\t\treturn it == loops_[k].rpc.end() || !it->second.is_retired(*link);", "\t\treturn true;")],
    # rotate_test calls, held-caller, held-server (A2): the replacement's table closes the old link
    "close-old-at-new": [("include/consensus/transport/host_transport_rpc.h", "\tpeer.current.link = &link;\n\tpeer.redial.reset();",
                          "\tfor (auto &t : peer.retired)\n\t\tt.link->connection->abort();\n\tpeer.current.link = &link;\n\tpeer.redial.reset();")],
    # rotate_test groups-sender, groups-receiver (A3): a group's frames move to the newest link at its hellos
    "groups-follow-new": [("include/consensus/transport/host_transport_links.h", "\tif (lane.link) {\n\t\tlane.later.push_back({&link});", "\tif (false) {\n\t\tlane.later.push_back({&link});")],
    # rotate_test groups-window (F3): the group link's receive bound keeps the old link's window when the next takes over
    "arriving-kept": [("include/consensus/transport/host_transport_send.h", "\tlane.arriving.clear();\n", "")],
    # rpc uncalled-requeued (F1): a drain ends this end's unqueued calls not_processed
    "uncalled-requeued": [("\t\tfor (auto h : stopped)\n\t\t\tif (calls_.count(h))\n\t\t\t\tunprocessed(h);",
                           "\t\tfor (auto h : stopped)\n\t\t\tif (calls_.count(h))\n\t\t\t\tcalls_.at(h).called ? unprocessed(h) : finish(h, {Outcome::not_processed});")],
    # rpc closed-requeued, rpc_host_test fetch-waiting: a connection's end ends this end's unqueued calls not_processed
    "closed-requeued": [("\t\t\t\telse\n\t\t\t\t\tunprocessed(h);", "\t\t\t\telse\n\t\t\t\t\tfinish(h, {Outcome::not_processed});")],
    # rpc raced-requeued, rotate_test peer-calls (F2): a Call that crossed the peer's Drain ends not_processed
    "raced-requeued": [("if (requeue_ && !c.serving && c.out.queued == p.bytes.size())", "if (false)")],
    # rpc raced-requeued, rotate_test peer-calls (F7): a streamed Call that crossed the peer's Drain ends not_processed
    "raced-streamed-requeued": [("if (requeue_ && !c.serving && c.out.queued == p.bytes.size())",
                                 "if (requeue_ && !c.serving && p.end && c.out.queued == p.bytes.size())")],
    # rpc_host_test peer-shutdown (D8, review C1): every hand-back by a peer's Drain is placed again
    "peer-drain-unbounded": [("include/consensus/transport/host_transport_rpc.h", "\tif (r.unread && std::exchange(it->second.unread, true))\n", "\tif (false)\n")],
    # rotate_test redial (R4's bound): a failed dial re-arms the redial for queued frames
    "redial-after-failed": [("include/consensus/transport/host_transport_send.h", "lane.lost_since = dialed == Dialed::lost ?", "lane.lost_since = dialed != Dialed::up ?")],
    # rotate_test redial: lost dials re-arm for queued frames with no end
    "redial-unbounded": [("include/consensus/transport/host_transport_send.h", "\treturn here.at.scheduler.now() - it->second.lost_since < std::uint64_t(window);", "\treturn window != 0;")],
    # rotate_test redial: remove_node leaves the removed node's queued frames
    "remove-keeps-frames": [("include/consensus/transport/host_transport_hosting.h", "\t\t\tdrop(there, it->second);\n\t\t\tit->second.later.clear();  // aborted with the rest: none becomes the group link\n", "")],
    # rotate_test redial (R4): lost dials do not redial for queued frames
    "frames-not-waiting": [("include/consensus/transport/host_transport_send.h", "\tif (it == here.lanes.end() || it->second.active.empty() || !it->second.lost_since)\n\t\treturn false;",
                            "\tif (true)\n\t\treturn false;")],
    # rpc_host_test fetch (Linux, where SO_NOSIGPIPE is missing): the host does not ignore SIGPIPE
    "sigpipe-default": [("test/transport/rpc_host_test.cc", "\tstd::signal(SIGPIPE, SIG_IGN);", "\t(void)0;")],
}


def git(*args, env=None, data=None):
    return subprocess.run(["git", *args], check=True, capture_output=True, env=env, input=data).stdout.decode().strip()


def main():
    if sys.argv[1:] == ["--list"]:
        print("\n".join(MUTANTS))
        return 0
    ref, name = sys.argv[1], sys.argv[2]
    texts = {}
    for edit in MUTANTS[name]:
        path, search, replace = edit if len(edit) == 3 else (PATH, *edit)
        text = texts.setdefault(path, git("show", f"{ref}:{path}") + "\n")
        if text.count(search) != 1:
            sys.exit(f"{name}: mutation point found {text.count(search)} times in {path}")
        texts[path] = text.replace(search, replace)
    with tempfile.TemporaryDirectory(dir=os.path.join(git("rev-parse", "--git-common-dir"))) as tmp:
        env = dict(os.environ, GIT_INDEX_FILE=os.path.join(tmp, "index"))
        git("read-tree", ref, env=env)
        for path, text in texts.items():
            blob = git("hash-object", "-w", "--stdin", data=text.encode())
            git("update-index", "--cacheinfo", f"100644,{blob},{path}", env=env)
        tree = git("write-tree", env=env)
    print(git("commit-tree", tree, "-p", git("rev-parse", ref), "-m", f"Mutant {name}: {', '.join(texts)}"))
    return 0


if __name__ == "__main__":
    sys.exit(main())

#!/usr/bin/env python3
"""Writes a mutant: a commit on top of REF whose only change is one seeded fault, on no branch.
The plain test run at it with `campaign job submit --fails-without --commit SHA` proves the test
catches the fault.

    test/transport/mutant_commit.py REF NAME       prints the mutant commit's sha
    test/transport/mutant_commit.py --list          names every mutant

Each mutant is (file, search, replace), or a list of them; each search must occur exactly once."""
import os
import subprocess
import sys
import tempfile

T = "include/consensus/transport/"
MUTANTS = {
    # deadline.h (A1)
    "no-extension": (T + "deadline.h", "\t\tif (self.extend_late_ && !self.extended_)\n", "\t\tif (false)\n"),
    "uncapped": (T + "deadline.h", "return late > wheel::timer_wheel::tick ? std::min(late, timeout) : 0;",
                 "return late > wheel::timer_wheel::tick ? late : 0;"),
    "twice": (T + "deadline.h", "\t\tif (self.extend_late_ && !self.extended_)\n", "\t\tif (self.extend_late_)\n"),
    "wake-ignores-extension": (T + "deadline.h", "\t\tif (state_ != outcome::pending)\n\t\t\treturn;\n\t\tstate_ = outcome::woken;",
                               "\t\tif (state_ != outcome::pending || extended_)\n\t\t\treturn;\n\t\tstate_ = outcome::woken;"),
    "entry-left-armed": (T + "deadline.h", "\t\tif (armed())\n\t\t\tloop_.cancel(*this);\n\t\tleave();", "\t\tleave();"),
    # node_pins.h (A2)
    "pin-any-node": (T + "node_pins.h", "if (expected && found != expected)", "if (false)"),
    "pin-self": (T + "node_pins.h", "if (found == local_)", "if (false)"),
    "pin-unpinned": (T + "node_pins.h", "\t\tif (!found)\n", "\t\tif (false)\n"),
    # connection.h (A4, T8's transport half)
    "close-drops-queue": (T + "connection.h", "\t\tclosing_ = true;\n\t\twake_writer();", "\t\tclosing_ = true;\n\t\tout_.clear();\n\t\twake_writer();"),
    "no-close-notify": (T + "connection.h", "if (end_ == ConnectionEnd::open) {\n\t\t\t\tfor (int r;", "if (false) {\n\t\t\t\tfor (int r;"),
    "no-keepalive": (T + "connection.h", "\t\t\t\t\tput_length(0);\n", "\t\t\t\t\t(void)0;\n"),
    # connection.h (security review S1, N2)
    "fail-closes-fd": (T + "connection.h", "\t\t\t::shutdown(socket_.native_handle(), SHUT_RDWR);\n\t\t\tsocket_.cancel(ignored);",
                       "\t\t\tsocket_.close(ignored);"),
    # connection_test writer_yields (hunt-rotate-held-tsan): the writer refills and writes again without a loop turn
    "writer-no-yield": (T + "connection.h", "\t\t\t\t\tco_await task::yield();  // one write per loop turn", "\t\t\t\t\t(void)0;  // one write per loop turn"),
    # links.h (transport-admission N9): an unknown address evicts a peer's pending handshake
    "no-peer-priority": (T + "links.h", "const bool peer = routed(source);", "const bool peer = false;"),
    # connection_test fd_reuse_reader (round 2 N13): frames read with the one that ended it still reach the handler
    "deliver-after-end": (T + "connection.h", "while (end_ == ConnectionEnd::open && in_.size() - at >= 4) {", "while (in_.size() - at >= 4) {"),
    # connection_test dead_extends (round 3 N14): the dead-peer wait does not take the late rule
    "dead-no-extend": (T + "connection.h", "late_deadline dead(loop_, options_.dead_after);", "late_deadline dead(loop_, options_.dead_after, false);"),
    "ssl-after-end": (T + "connection.h", "if (end_ != ConnectionEnd::open)\n\t\t\tthrow", "if (false)\n\t\t\tthrow"),
    # one stuck deadline for all of a flush's waits, not one per wait
    "stuck-spans-flush": [
        (T + "connection.h", "\t\twhile (sent_ != sending_.size()) {", "\t\tlate_deadline whole(loop_, options_.dead_after);\n\t\tspan_ = &whole;\n\t\twhile (sent_ != sending_.size()) {"),
        (T + "connection.h", "\t\tstd::string().swap(sending_);  // an idle", "\t\tspan_ = nullptr;\n\t\tstd::string().swap(sending_);  // an idle"),
        (T + "connection.h", "\t\tlate_deadline stuck(loop_, options_.dead_after);\n\t\ttry {",
         "\t\tlate_deadline own(loop_, options_.dead_after);\n\t\tlate_deadline &stuck = span_ ? *span_ : own;\n\t\ttry {"),
        (T + "connection.h", "\tstd::size_t sent_ = 0;", "\tlate_deadline *span_ = nullptr;\n\tstd::size_t sent_ = 0;"),
    ],
    # connection.h (transport-groups review F1, F4, F5: a draining queue keeps a write wait alive)
    "stuck-ignores-drain": (T + "connection.h", "\t\t\tif (!drained(before)) {", "\t\t\tif (true) {"),
    "stuck-never-fails": (T + "connection.h", "\t\t\tif (!drained(before)) {", "\t\t\tif (false) {"),
    "stuck-equal-drains": (T + "connection.h", "return before && now && *now < *before;", "return before && now && *now <= *before;"),
    # the queue sampled when the flush begins, before its own writes (round 2's sampling point)
    "stuck-samples-before-flush": [
        (T + "connection.h", "\t\twhile (sent_ != sending_.size()) {", "\t\tflush_queued_ = unacknowledged();\n\t\twhile (sent_ != sending_.size()) {"),
        (T + "connection.h", "\t\tconst auto before = unacknowledged();", "\t\tconst auto before = flush_queued_;"),
        (T + "connection.h", "\tstd::size_t sent_ = 0;", "\tstd::optional<std::size_t> flush_queued_;\n\tstd::size_t sent_ = 0;"),
    ],
    # deadline.h, connection.h (fix round 2: a late keepalive goes at once)
    "late-always-extends": (T + "deadline.h", "if (self.extend_late_ && !self.extended_", "if (!self.extended_"),
    "keepalive-extends": (T + "connection.h", "late_deadline idle(loop_, options_.keepalive, false);",
                          "late_deadline idle(loop_, options_.keepalive);"),
    # consensus-quiescence A2: LeaderGone dropped for one group, and in Core
    "leader-gone-skips-one": ("include/consensus/driver_calls.h", "g.notices.emplace_back(LeaderGone{node}); mark_ready(g);",
                              "if (&g != groups_.begin()->second.get()) { g.notices.emplace_back(LeaderGone{node}); mark_ready(g); }"),
    "node-gone-unreported": (T + "host_transport_links.h", "if (link.lane == LinkLane::Control && !loops_[k].stopping)", "if (false)"),
    "leader-gone-ignored": ("include/consensus/core_election.h", "\tfollower(0, output); leader_contact_ = 0;\n", "\t(void)output;\n"),
    # links.h (A4's tie-break, A1's lookup)
    "refuse-when-offered": (T + "links.h", "return !offered || offered == lapsed || peer < pins_.local();", "return !offered || offered == lapsed;"),
    "accept-when-offered": (T + "links.h", "return !offered || offered == lapsed || peer < pins_.local();", "return true || offered;"),
    # links.h (consensus-links-boot-tiebreak): a held or offered link of another boot is never checked again
    "skip-boot-recheck": (T + "links.h", "held->remote.boot == remote.boot || !options_.check_boot)", "held->remote.boot == remote.boot || true)"),
    "draining-counts": (T + "links.h", "it->second.link && !it->second.link->connection->draining() ? &*it->second.link",
                        "it->second.link ? &*it->second.link"),
    "lookup-no-wake": (T + "links.h", "\t\t\troute.endpoints = interleave(found, route.address.port);\n\t\troute.waiting.wake_all();",
                       "\t\t\troute.endpoints = interleave(found, route.address.port);"),
    # links.h (security review S2, N1)
    "abandon-keeps-dial": (T + "links.h", "handshook\n\t\t\tconnection->abort();\n\t\t\tforget(connection);\n\t\t\tco_return false;",
                           "handshook\n\t\t\tco_return false;"),
    "refuse-newest": (T + "links.h", "\t\telse if (handshaking_.size() >= options_.handshakes) {\n\t\t\tdrop = std::find_if(",
                      "\t\telse if (handshaking_.size() >= options_.handshakes) {\n\t\t\treturn abort();\n\t\t\tdrop = std::find_if("),
    "no-source-cap": (T + "links.h", ">= options_.handshakes_per_source", ">= std::size_t(-1)"),
    # links.h: gcc (13, 16) miscompiles a co_await in the right operand of && (run with g++)
    "dial-one-expression": (T + "links.h", "\t\tif (!connection)\n\t\t\tco_return false;\n\t\tco_return co_await offer(",
                            "\t\tco_return connection && co_await offer("),
    # host_transport.h, links.h (transport-groups A1, A2)
    "bulk-ahead-of-control": (T + "host_transport_send.h", "\t\tif (lane.rings[control_ring].size) {",
                              "\t\tif (lane.rings[control_ring].size && !lane.rings[data_ring].size) {"),
    # consensus-transport-budgets: the defaults count payload only (A3), and posts between loops unbounded (A4)
    "payload-budgets": (T + "host_transport.h", "std::uint64_t window = 2 * data_frame_bound(), data_queue = 4 * data_frame_bound();",
                        "std::uint64_t window = 2 * control_frame_bound({}), data_queue = 4 * control_frame_bound({});"),
    "post-unbounded": (T + "host_transport_send.h", "(to != loop && !hold_post(here, node, lane, route.group, kind == FrameKind::data, frame.size()))", "false"),
    # A7: a served fetch reply is charged only as its frames queue
    "fetch-uncharged": (T + "host_transport_fetch.h", "\t\t\tif (!serving_.try_acquire(n, n))\n\t\t\t\treturn stop(c, rpc::Code::overloaded);\n\t\t\tstate->held = rpc::Charge(serving_, n);\n", ""),
    "no-credit": (T + "host_transport_send.h", "return !a.data.empty() && (!a.outstanding || a.outstanding + a.data.front().size() <= options_.window);",
                  "return !a.data.empty();"),
    "reader-loop-delivers": (T + "host_transport_receive.h", "\t\tif (to == k) {\n\t\t\tdeliver(k, std::move(moved));",
                             "\t\tif (true) {\n\t\t\tdeliver(k, std::move(moved));"),
    "no-hand-off": (T + "links.h", "Links *home = owner ? owner(peer, remote->lane) : nullptr;", "Links *home = nullptr;"),
    # host_transport.h (transport-groups review F3: credit comes back)
    "no-credit-on-refuse": (T + "host_transport_receive.h", "\t\tif (r.data)\n\t\t\towe_for", "\t\tif (r.data && taken)\n\t\t\towe_for"),
    "no-reset-on-end": (T + "host_transport_send.h", "\t\ta.outstanding = 0;\n\t\ta.in = 0;", "\t\ta.in = 0;"),
    # host_transport.h (transport-identity A1: the per-frame rule, R7, and the group-open exchange)
    "admit-unstored": (T + "host_transport.h", "\tif (!held)\n\t\treturn Admission::unstored;\n", ""),
    "admit-unopened": (T + "host_transport.h", "\tif (!opened)\n\t\treturn Admission::unopened;\n", ""),
    "admit-misrouted": (T + "host_transport.h", "\tif (route.destination != held)\n\t\treturn Admission::misrouted;\n", ""),
    "admit-spoofed": (T + "host_transport.h", "source && source->node != node)", "source && source->node != node && false)"),
    "open-cluster": (T + "host_transport.h", "\tif (remote.cluster != local.cluster)\n\t\treturn \"cluster\";\n", ""),
    "open-group": (T + "host_transport.h", "\tif (remote.group != local.group)\n\t\treturn \"group\";\n", ""),
    "open-epoch": (T + "host_transport.h", "\tif (remote.epoch != local.epoch)\n\t\treturn \"epoch\";\n", ""),
    "open-profile": (T + "host_transport.h", "\tif (remote.profile != local.profile)\n\t\treturn \"profile\";\n", ""),
    "closed-ignored": (T + "host_transport_receive.h", "\t\tlane.opened.erase(kronuz::journal::get64(rest));\n\t\t++here.stats.closed;",
                       "\t\t++here.stats.closed;"),
    "open-once": (T + "host_transport_send.h", "\tif (carried == a.open.serial)\n\t\treturn 0;", "\tif (carried)\n\t\treturn 0;"),
    # host_transport.h (transport-feed-scan A3: the ready rings)
    "ring-at-front": (T + "host_transport_send.h",
                      "\tif (r.size++)\n\t\tlane.active.find(r.tail)->next[ring] = id;\n\telse\n\t\tr.head = id;\n\tr.tail = id;",
                      "\ta.next[ring] = r.head;\n\tr.head = id;\n\tif (!r.size++)\n\t\tr.tail = id;"),
    "uncredited-kept": (T + "host_transport_receive.h", "\t\t\there.stats.uncredited -= credited;\n", ""),
    "store-keeps-opens": (T + "host_transport_hosting.h", "\there.stored[group] = {incarnation, ++here.serial};\n\tunopen(here, group);",
                          "\there.stored[group] = {incarnation, ++here.serial};"),
    # transport-feed-scan review F3: the per-connection generation rule on the group loop
    "no-generation-clear": (T + "host_transport_receive.h", "\t\tconnection.generation = batch.peer.generation;\n\t\tconnection.groups.clear();",
                            "\t\tconnection.generation = batch.peer.generation;"),
    "no-current": (T + "host_transport_receive.h", "const bool current = batch.peer.generation == connection.generation;", "const bool current = true;"),
    # transport-feed-scan review G1: owe's merge keeps only the first record's bytes per group
    "coalesce-drops-credit": (T + "host_transport.h", "\t\t\t\tv[m - 1].bytes += v[i].bytes;\n", "\t\t\t\t(void)0;\n"),
    # consensus-transport A1, A2: hold (T3), Drain before a lane_idle close (D7, T8), the reader (T5)
    "hold-ignored": (T + "host_transport_rpc.h", "\t++loops_[k].rpc[node].holds;\n", "\t(void)loops_[k].rpc[node];\n"),
    "rpc-no-drain": (T + "host_transport_rpc.h", "\tlane->drain();\n\trpc_ready(k, node);", "\tlink.connection->close();"),
    "lane-via-other-loop": (T + "host_transport_receive.h", "\tif (frame.size() >= 4 && frame.substr(0, 4) == \"DTRP\")\n\t\treturn rpc_arrived(k, link, frame);",
                            "\tif (frame.size() >= 4 && frame.substr(0, 4) == \"DTRP\") {\n\t\tconst auto o = (k + 1) % std::uint32_t(loops_.size());\n\t\ton(o, [this, k, node = link.peer, f = std::string(frame)] { on(k, [this, k, node, f] {\n\t\t\tif (auto *l = loops_[k].rpc[node].link)\n\t\t\t\trpc_arrived(k, *l, f);\n\t\t}); });\n\t\treturn;\n\t}"),
    # transport-receive-bound: what a connection's frames hold before their group loop takes them
    "data-unbounded": [
        (T + "host_transport_receive.h", "} else if (held.data && held.data + frame.size() > options_.window) {\n\t\t++here.stats.overrun;  // past", "} else if (false) {\n\t\t++here.stats.overrun;  // past"),
        (T + "host_transport_receive.h", "} else if (held.data && held.data + frame.size() > options_.window) {\n\t\t++here.stats.overrun;\n", "} else if (false) {\n\t\t++here.stats.overrun;\n"),
    ],
    "control-unbounded": [
        (T + "host_transport_receive.h", "if (held.frames >= options_.arriving) {\n\t\t\t++here.stats.flooded;\n\t\t\trelease(lane.arriving", "if (false) {\n\t\t\t++here.stats.flooded;\n\t\t\trelease(lane.arriving"),
        (T + "host_transport_receive.h", "if (held.frames >= options_.arriving) {\n\t\t\t++here.stats.flooded;\n\t\t\trelease(it->held", "if (false) {\n\t\t\t++here.stats.flooded;\n\t\t\trelease(it->held"),
    ],
    # transport-group-bytes: what a connection owes (Owing) and the feed's order
    "owing-keeps-prefix": (T + "host_transport.h", "\t\tif (repaid_ * 2 >= records_.size())\n\t\t\tdrop_repaid();\n", ""),
    "closes-unbounded": (T + "host_transport.h", "if (r.close && closes_ < closes) {", "if (r.close) {"),
    "owed-before-control": [
        (T + "host_transport_send.h", "\t\tif (lane.rings[control_ring].size) {\n\t\t\tauto [id, a] = pop(lane, control_ring, stats);",
         "\t\tif (!lane.owed.empty()) {\n\t\t\tfed += repay(k, lane, stats);\n\t\t\tcontinue;\n\t\t}\n\t\tif (lane.rings[control_ring].size) {\n\t\t\tauto [id, a] = pop(lane, control_ring, stats);"),
    ],
    # security review S1: a read that fails after handing frames over leaves them for the next read
    "read-fails-unflushed": (T + "connection.h",
                             "\t\t\t\tif (on_read)\n\t\t\t\t\ton_read();  // the frames this read handed over, even when it then failed\n\t\t\t\tif (failed)\n\t\t\t\t\tstd::rethrow_exception(failed);",
                             "\t\t\t\tif (failed)\n\t\t\t\t\tstd::rethrow_exception(failed);\n\t\t\t\tif (on_read)\n\t\t\t\t\ton_read();"),
    # security review N2: a zero identity stored
    "store-zero": (T + "host_transport_hosting.h", "open.cluster == Identity{} || open.group == Identity{} || open.epoch == Identity{})", "false)"),
    # the control: Detent:73e96d6's rule, only a sender that votes in the receiver's membership
    "voters-only": (T + "host_transport.h", "source && source->node != node)",
                    "!source || source->role == kronuz::consensus::MemberRole::Learner || source->node != node)"),
    # driver.h, worker.h (consensus-driver-install: a Driver group's install)
    "no-transfer-out": ("include/consensus/driver_install.h",
                        "\t\tsink_(g.id, SendTransfer{out->session.peer, std::string(out->bytes.data(), out->bytes.size())});\n", ""),
    "failed-validates": ("include/consensus/driver_install.h",
                         "else { const auto result = w.reject_snapshot_validation(*id); taken = result == CancelResult::Canceled || result == CancelResult::Pending; }",
                         "else { taken = w.validation_succeeded(*id, token) == ValidationAck::Accepted; }"),
    "activate-on-validated": ("include/consensus/driver_install.h", "if (taken) { in.validating = 0; } else { ++g.dropped; }",
                              "if (taken) { in.validating = 0; if (valid) { auto c = w.snapshot_context(*id); sink_(g.id, ActivateImage{token, {c->descriptor.through, c->descriptor.term}, *w.snapshot_image(*id)}); } } else { ++g.dropped; }"),
    "activation-wait-maintains": ("include/consensus/worker_turn.h",
                                  "if (installation_waiting()) { if (core_->busy()) { ingest(core_->step(current_time)); } return TurnResult::Blocked; }",
                                  "if (installation_waiting()) { maintenance(); return fenced() ? TurnResult::Fenced : maintenance_io_ ? TurnResult::IOPending : capture_funding_pressure_ ? TurnResult::Pressure : TurnResult::Maintenance; }"),
    "orphan-no-wake": ("include/consensus/driver_loop.h",
                       "if (g.install && g.install->channel.incoming_snapshot()) {",
                       "if (false && g.install && g.install->channel.incoming_snapshot()) {"),
    # groups_test_cluster.h (consensus-inline-sync-loop A1): the journal syncs on its loop, as InlineCompletion
    "sync-on-loop": ("test/transport/groups_test_cluster.h",
                     "\t\tco_await driver_->run(std::move(operation), std::move(token));\n",
                     "\t\tif (const auto ms = delay.exchange(0))\n\t\t\tstd::this_thread::sleep_for(std::chrono::milliseconds(ms));\n"
                     "\t\tj::InlineCompletion inline_io;\n\t\tco_await inline_io.run(std::move(operation), std::move(token));\n"),
    # groups_test_fetch.cc fetch-alongside (consensus-inline-sync-loop R3-F1): the leader's own slow sync no longer excuses the term
    "leads-ignores-leader-sync": ("test/transport/groups_test_fetch.cc",
                                  "leads = kept || stalled >= 1'000 || kernel >= 1'000 || led >= 1'000;",
                                  "leads = kept || stalled >= 1'000 || kernel >= 1'000;"),
    # consensus-compat A4 (docs/mechanisms/hello.md, Refusals; node_hello_test, hello_test, compat_test)
    "accept-disjoint-wire": (T + "node_hello.h", "\tif (!negotiate_wire(remote, local))\n", "\tif (false)\n"),
    "accept-longer-hello": (T + "hello.h", "\tif (bytes.size() > size)\n", "\tif (false)\n"),
    "accept-reserved-flag": (T + "node_hello.h", "\tif (flags & ~hello_refused)\n", "\tif (false)\n"),
    "accept-other-version": (T + "hello.h", "\tif (!kronuz::journal::judge(format, bytes))\n", "\tif (!format.version(bytes))\n"),
    "ignore-write-version": ("include/consensus/membership.h", "\tif (needed > version) {", "\tif (false) {"),
    "storage-skips-judge": ("include/consensus/storage.h", "\t\tkronuz::journal::judge(batch_format, bytes);\n", ""),
    "core-ignores-write-version": ("include/consensus/core_membership.h",
                                   "\tif (membership_version_of(change.next) > configuration_version()) {", "\tif (false) {"),
    "worker-drops-write-version": ("include/consensus/worker_open.h", "\tcore_->write_version(write_version_);\n", ""),
    "checkpoint-skips-judge": ("include/consensus/checkpoint.h", "\tkronuz::journal::judge(checkpoint_format, bytes);\n", ""),
    "closed-skips-judge": ("include/consensus/core.h", "\tkronuz::journal::judge(closed_detail::format, bytes);\n", ""),
    "membership-skips-judge": ("include/consensus/membership.h", "{ unsupported_membership(version); }",
                               "{ throw Corruption(\"membership version\"); }"),
    "core-throws-unknown-membership": ("include/consensus/core_receive.h", "catch (const kronuz::journal::Unsupported&) { return false; }",
                                       "catch (const kronuz::journal::Corruption&) { return false; }"),
    "codec-passes-unsupported": (T + "codec.h", '(void)received("control entry", [&] { return decode_membership(payload); });',
                                 "(void)decode_membership(payload);"),
    # consensus-compat round 5 (correctness review F1, F3, F4, N1)
    "snapshot-passes-unsupported": ("include/consensus/snapshot.h",
                                    'received("snapshot membership", [&] { return decode_membership(bytes); })', "decode_membership(bytes)"),
    "worker-skips-admit": ("include/consensus/worker_open.h", "auto frontier = store_.recover(replay, restore, admit);",
                           "(void)admit; auto frontier = store_.recover(replay, restore);"),
    "driver-drops-write-version": ("include/consensus/driver_calls.h", "\tgroup->worker->write_version(write_version_);\n", ""),
    "driver-skips-open-groups": ("include/consensus/driver_calls.h",
                                 "\tfor (auto& [id, group] : groups_) { if (group->worker) { group->worker->write_version(version); } }\n", ""),
    # the journal pinned before journal-reopen-after-restore: a closed group reopens before its restore
    "journal-reopens-before-restore": ("CMakeLists.txt", "GIT_TAG 9e507b4b93c81fd2986b96cd614b10335664aab0",
                                       "GIT_TAG fa01cdef33da3d5ac082c2d2940212012ab8cb12"),
    "links-accepts-raised-range": (T + "links.h",
                                   "if (options_.wire_min > wire_floor || options_.rpc_min > rpc_floor || options_.wire_max > wire_version)",
                                   "if (false)"),
}


def git(*args, env=None, data=None):
    return subprocess.run(["git", *args], check=True, capture_output=True, env=env, input=data).stdout.decode().strip()


def main():
    if sys.argv[1:] == ["--list"]:
        print("\n".join(MUTANTS))
        return 0
    ref, name = sys.argv[1], sys.argv[2]
    edits = MUTANTS[name] if isinstance(MUTANTS[name], list) else [MUTANTS[name]]
    texts = {}
    for path, search, replace in edits:
        text = texts.setdefault(path, git("show", f"{ref}:{path}"))
        if text.count(search) != 1:
            sys.exit(f"{name}: mutation point found {text.count(search)} times in {path}")
        texts[path] = text.replace(search, replace)
    with tempfile.TemporaryDirectory(dir=os.path.join(git("rev-parse", "--git-common-dir"))) as tmp:
        env = dict(os.environ, GIT_INDEX_FILE=os.path.join(tmp, "index"))
        git("read-tree", ref, env=env)
        for path, text in texts.items():
            blob = git("hash-object", "-w", "--stdin", data=(text + "\n").encode())
            git("update-index", "--cacheinfo", f"100644,{blob},{path}", env=env)
        tree = git("write-tree", env=env)
    print(git("commit-tree", tree, "-p", git("rev-parse", ref), "-m", f"Mutant {name}: {', '.join(texts)}"))
    return 0


if __name__ == "__main__":
    sys.exit(main())

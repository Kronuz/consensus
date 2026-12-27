#!/usr/bin/env python3
"""Writes a node-admission mutant with mutant_commit.py's machinery: a commit on top of REF whose
only change is one seeded fault. The plain admission_nodes_test run at it with `campaign job submit
--fails-without --commit SHA` proves the test catches the fault.

    test/transport/admission_mutants.py REF NAME   prints the mutant commit's sha
    test/transport/admission_mutants.py --list      names every mutant"""
import os
import sys

sys.dont_write_bytecode = True
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import mutant_commit  # noqa: E402

T = "include/consensus/transport/"
mutant_commit.MUTANTS = {
    # A1, pre-approved pins: a dial takes any verified certificate as the node it meant to reach
    "no-pin-check": (T + "node_pins.h", '\t\tif (!found)\n\t\t\trefuse(PinFault::unpinned, "unpinned peer certificate");',
                     "\t\tif (!found)\n\t\t\treturn expected;"),
    # A1, cluster CA: a first join re-pins a node pinned to another certificate
    "no-repin-check": (T + "node_pins.h", "\t\tif (entry.pin)\n\t\t\trefuse(PinFault::repinned",
                       "\t\tif (false)\n\t\t\trefuse(PinFault::repinned"),
    # A1: a secret matches any digest (issue: a wrong secret joins)
    "any-token": (T + "admission_join.h", "\treturn CRYPTO_memcmp(presented.data(), digest.data(), digest.size()) == 0;",
                  "\treturn (void)presented, true;"),
    # A1: the joiner takes a member of another cluster (issue: the cluster token's secret goes out)
    "join-any-cluster": (T + "admission_join.h", "\tif (offer.cluster != cluster)\n", "\tif (false)\n"),
    # A1: the joiner takes any offered CA, whatever keys it pins (issue: ca)
    "join-unpinned-ca": (T + "admission_join.h", "return pinned(c) && chains_to(", "return chains_to("),
    # consensus-rotate A4: the joiner checks its first pin only (pins: {B, A} at a member under A is refused ca)
    "join-first-pin": (T + "admission_join.h", "std::find(pins.begin(), pins.end(), key_pin(c.get())) != pins.end()",
                       "!pins.empty() && pins.front() == key_pin(c.get())"),
    # consensus-rotate A4: Joined::ca holds the issuing CA alone (pins: B then A)
    "join-ca-issuer-only": (T + "admission_join.h", "\tfor (const auto &c : cas)\n\t\tjoined.ca +=",
                            "\tfor (const auto &c : std::span(cas).first(1))\n\t\tjoined.ca +="),
    # pins (D6 item 3): Joined::ca keeps the offer's order, not the issuing CA first
    "join-ca-offer-order": (T + "admission_join.h", "\tstd::rotate(cas.begin(), issuer, issuer + 1);", "\t(void)issuer;"),
    # A1: a version 1 token reads as malformed, not version (issue)
    "token-no-version": (T + "admission_join.h", "\t\tthrow JoinRefused(JoinFault::version, \"the token is not version 2\");",
                         "\t\tthrow JoinRefused(JoinFault::malformed, \"the token is not version 2\");"),
    # consensus-issuer-seconds A1: the fixed 300 s backdate returns (short: a 30 s certificate's renewal point precedes its issue, a year's is not 1 h back)
    "backdate-300": (T + "admission_join.h",
                     "const long backdate = long(std::min<std::time_t>(3600, (until - now) / 12));", "const long backdate = 300;"),
    # A2: the issuer signs each request anew (issue: two joins with one key get two certificates)
    "sign-each-time": (T + "admission_join.h", "if (recent.node != assignment.node || recent.certificate.empty()) {", "if (true) {"),
    # A2: Joined::save writes each file in place (save: a killed save leaves a part)
    "save-in-place": (T + "admission_join.h", 'inline std::string staged_name(const char *name) { return std::string(name) + ".new"; }',
                      "inline std::string staged_name(const char *name) { return std::string(name); }"),
    # join-identity-sync A1: the identity files synced with a raw fsync, outside the IO's flush
    # mode (save: macOS full mode makes no F_FULLFSYNC for them; Linux's seam sees no fsync)
    "save-raw-fsync": [
        (T + "admission_join.h", "#include <completion/io.h>\n", "#include <completion/io.h>\n#include <completion/posix_file.h>\n"),
        (T + "admission_join.h", '\t\tnaming("sync", files.front().name, [&] { io.sync_files(handles); });\n',
         '\t\tnaming("sync", files.front().name, [&] {\n'
         "\t\t\tfor (auto *handle : handles)\n"
         "\t\t\t\tif (::fsync(dynamic_cast<kronuz::journal::detail::PosixFile &>(*handle).native_handle()) != 0)\n"
         "\t\t\t\t\tthrow std::system_error(errno, std::generic_category());\n"
         "\t\t});\n"),
    ],
    # join-identity-sync A1: the renames never made durable (save: no directory sync is counted)
    "save-no-directory-sync": [
        (T + "admission_join.h", '\t\t\t\tnaming("sync the directory before", name, [&] { io.sync_directory(); });\n',
         "\t\t\t\t(void)0;\n"),
        (T + "admission_join.h", '\t\tnaming("sync the directory after", files.back().name, [&] { io.sync_directory(); });\n', ""),
    ],
    # connection_test peer_gone: a connection's writes raise SIGPIPE on a closed peer
    "send-signals": (T + "connection.h", "data, std::size_t(n), MSG_NOSIGNAL);", "data, std::size_t(n), 0);"),
    # R5: a connection authenticated before its node's removal still becomes a link (epoch_*)
    "links-no-epoch": (T + "links.h", "return it != since_.end() && pins_.current(link.peer, it->second.epoch);", "return true;"),
    # the joiner sends its secret to a member whose own leaf is another CA's (issue)
    "join-unchained-issuer": (T + "admission_join.h",
                              "return pinned(c) && chains_to(member.get(), SSL_get_peer_cert_chain(stream.native_handle()), c.get());", "return pinned(c);"),
    # Joined::save takes any IO's file mode for the key (save: a 0644 IO's key is written)
    "save-key-any-mode": (T + "admission_join.h", "\t\tif (file.secret && (handle->inspect().permissions & 077))\n",
                          "\t\tif (false)\n"),
    # A4: pins over the certificate's DER, not its key (renew: a renewed certificate is refused)
    "pin-der": (T + "node_pins.h", "\t\tconst auto digest = key_pin(leaf.get());", "\t\tFingerprint digest{};\n\t\tunsigned length = 0;\n\t\t(void)X509_digest(leaf.get(), EVP_sha256(), digest.data(), &length);"),
    # A4: a reload keeps the links whose chain no longer verifies (reload)
    "reload-keeps-links": (T + "links.h", "\t\t\t\t\t++stats_.unverified;\n\t\t\t\t\tlink->connection->abort();", "\t\t\t\t\t++stats_.unverified;"),
    # A4: a reload keeps verifying against the old CAs (reload)
    "reload-keeps-trust": (T + "node_pins.h", "\t\td.trust = std::move(trust);", "\t\t(void)trust;"),
    # A4: a call within the redial spacing waits for its deadline (redial, and reload's relink)
    "redial-at-deadline": (T + "host_transport_send.h", "if (which == LinkLane::Bulk && waiting(k, node) && !here.rpc[node].redial) {",
                           "if (false && which == LinkLane::Bulk && waiting(k, node) && !here.rpc[node].redial) {"),
    # S1: any CSR key reaches verification (forged: the RSA-16384 CSR is verified, then refused)
    "csr-any-key": (T + "admission_join.h",
                    'if (key && EVP_PKEY_get_base_id(key) == EVP_PKEY_EC && EVP_PKEY_get_group_name(key, group, sizeof group, &n) == 1 &&\n\t\tstd::string_view(group, n) == "prime256v1" && EVP_PKEY_up_ref(key) == 1)',
                    "if (key && ((void)EVP_PKEY_get_group_name(key, group, sizeof group, &n), true) && EVP_PKEY_up_ref(key) == 1)"),
    # S1: the issuer verifies the CSR before the secret (forged: a wrong secret costs a verification)
    "issue-verify-first": (T + "admission_join.h", "\t\tconst auto assignment = co_await assign_(request);  // the secret, before any signature work\n",
                           "\t\tverified_.fetch_add(1, std::memory_order_relaxed);\n\t\tif (!join_detail::verifies(csr))\n"
                           "\t\t\tco_return join_refusal(JoinFault::malformed);\n\t\tconst auto assignment = co_await assign_(request);\n"),
    # A5: an acceptor skips the boot check (boot: a copy's dial links)
    "skip-boot-check": (T + "links.h", "\t\t\tif (options_.check_boot)\n\t\t\t\treason = co_await options_.check_boot(remote, loop_);",
                        "\t\t\tif (false)\n\t\t\t\treason = co_await options_.check_boot(remote, loop_);"),
    # A3: the join pool takes every joiner (flood: past the address's cap none is refused)
    "join-no-cap": (T + "admission_join.h", "\t\tif (s.open >= options_.per_source)\n\t\t\treturn std::nullopt;\n", ""),
    # A3: a joiner is never cut (flood: stalled joiners hold their slots)
    "join-no-slot-deadline": (T + "admission_join.h", "\t\t\t\tBounded slot(loop, options_.slot, stream);", "\t\t\t\tBounded slot(loop, std::chrono::hours(1), stream);"),
    # A3: no rate per address (flood: no joiner is delayed)
    "join-no-rate": (T + "admission_join.h", "\t\ts.tokens -= 1;\n", ""),
    # A2: a removal leaves the node's links up
    "remove-keeps-links": (T + "links.h", "\t\t\t\tfor (const auto *link : links_of(it->second))\n\t\t\t\t\tlink->connection->abort();",
                           "\t\t\t\tfor (const auto *link : links_of(it->second))\n\t\t\t\t\t(void)link;"),
    # consensus-founding A1 (founding_test): the leaf names its URI alone, whatever names it is given
    "alt-names-uri-only": (T + "admission_join.h", "\tfor (const auto &dns : names.dns)\n\t\tok = ok && add(GEN_DNS, dns);\n"
                           "\tfor (const auto &ip : names.ip)\n\t\tok = ok && add(GEN_IPADD, ip);\n", ""),
    # consensus-founding A1 (founding_test): found_node's leaf lives a year, not to the notAfter it is given
    "founded-leaf-a-year": (T + "founding.h", "key.get(), leaf_names, now, end).get());",
                            "key.get(), leaf_names, now, now + 365L * 24 * 3600).get());"),
    # consensus-founding F1 (founding_test): a DNS name checked by its characters alone, not label by label
    "dns-characters-only": (T + "admission_join.h", "\t\tif (!host_name(name))\n",
                            '\t\tif (name.empty() || name.find_first_not_of('
                            '"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-.") != std::string::npos)\n'),
    # consensus-founding F1 sweep (founding_test): a leaf's URI prefix taken as any nonempty text
    "prefix-any-text": (T + "admission_join.h",
                        "return !text.empty() && std::all_of(text.begin(), text.end(), [](char c) { return c > ' ' && c < 0x7f; });",
                        "return !text.empty();"),
    # consensus-founding F1 sweep (founding_test): found_ca's common name unchecked
    "ca-name-unchecked": (T + "founding.h", "\tif (!ca_name(common_name))\n", "\tif (false)\n"),
    # hunt-publish-empty-list A1 (founding_test): publish checks neither the list nor its names
    "publish-unchecked": (T + "admission_join.h", "\tcheck_names(files);\n", ""),
}

if __name__ == "__main__":
    sys.exit(mutant_commit.main())

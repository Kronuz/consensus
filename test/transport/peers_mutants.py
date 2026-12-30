#!/usr/bin/env python3
"""Writes a Peers close() mutant: a commit on top of REF whose only change in peers.h skips close() on
one path. The plain test at it (`campaign job submit --fails-without --commit SHA`) proves the
ctest case of the same name in test/transport/peers_test.cc catches it, and the other case does not.

    test/transport/peers_mutants.py REF NAME     prints the mutant commit's sha
    test/transport/peers_mutants.py --list       names every mutant"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import mutant_commit  # noqa: E402

P = "include/consensus/transport/peers.h"
mutant_commit.MUTANTS = {
    # close-stop: stop() shuts each connection's socket and leaves the rest of close() to its run's tail.
    "close-stop": (P, "\t\tfor (auto &connection : connections_)\n\t\t\tclose(connection);",
                   "\t\tfor (auto &connection : connections_)\n\t\t\tconnection->close();"),
    # close-fenced: a frame the Worker refuses as Fenced leaves its lane open.
    "close-fenced": (P, "\t\t\tif (result == kronuz::consensus::SubmitResult::Fenced)\n\t\t\t\tclose(connection);\n\t\t\telse {",
                     "\t\t\tif (result == kronuz::consensus::SubmitResult::Fenced) {\n\t\t\t} else {"),
    # close-throw: a channel whose session_open throws never hears session_closed.
    "close-throw": (P, "\ttry {\n\t\tlost = channel.session_open(session);\n\t} catch (...) {\n\t\tlost = true;\n\t}\n\ttry {\n\t\tchannel.session_closed(session);",
                    "\ttry {\n\t\tlost = channel.session_open(session);\n\t\tchannel.session_closed(session);"),
}

if __name__ == "__main__":
    sys.exit(mutant_commit.main())

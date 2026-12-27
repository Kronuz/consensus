#!/usr/bin/env python3
"""Applies every seeded fault of the mutant files to this checkout, with no build, and fails naming
each whose search text no longer occurs exactly once (a mutant that does not apply proves nothing).

    test/mutants_apply_test.py          checks the mutant_commit.py family, rpc_mutants.py, faultfs_mutants.py
                                        and dns_mutants.sh; driver_mutants.py and tools/mutants.sh have
                                        their own consensus_mutants_apply_ tests

The files named below are the whole set: a new test/*mutants*.py or test/transport/*mutants*.py missing from
it fails the check."""

import importlib.util
import pathlib
import subprocess
import sys
import tempfile

sys.dont_write_bytecode = True
ROOT = pathlib.Path(__file__).resolve().parent.parent
TRANSPORT = ROOT / "test" / "transport"
sys.path.insert(0, str(TRANSPORT))
import mutant_commit

COMMIT_FAMILY = [
    "test/transport/admission_mutants.py",
    "test/transport/peers_mutants.py",
    "test/transport/seeds_mutants.py",
    "test/transport/tls_mutants.py",
    "test/peers_wake_mutants.py",
    "test/follower_read_mutants.py",
    "test/read_lease_mutants.py",
]
OTHERS = [
    "test/mutants_apply_test.py",
    "test/transport/mutant_commit.py",
    "test/transport/rpc_mutants.py",
    "test/faultfs_mutants.py",
    "test/driver_mutants.py",
    "test/transport/dns_mutants.sh",
]


def load(path):
    spec = importlib.util.spec_from_file_location(pathlib.Path(path).stem, ROOT / path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def check(label, mutants, problems):
    """mutants: name -> [(path, count, search, replace)], applied in order to the checkout's text."""
    for name, edits in mutants.items():
        texts = {}
        for path, count, search, replace in edits:
            text = texts.setdefault(path, (ROOT / path).read_text())
            found = text.count(search)
            if found != count:
                problems.append(
                    f"{label}: {name}: its search text occurs {found} times in {path}, not {count}"
                )
                break
            if search == replace:
                problems.append(f"{label}: {name}: its replacement is its search text")
                break
            texts[path] = text.replace(search, replace)


def edits_of(value, default=None):
    edits = []
    for edit in value if isinstance(value, list) else [value]:
        path, search, replace = edit if len(edit) == 3 else (default, *edit)
        edits.append((path, 1, search, replace))
    return edits


def main():
    problems = []
    check(
        "test/transport/mutant_commit.py",
        {n: edits_of(v) for n, v in mutant_commit.MUTANTS.items()},
        problems,
    )
    for path in COMMIT_FAMILY:
        mutant_commit.MUTANTS = {}
        load(path)
        check(
            path, {n: edits_of(v) for n, v in mutant_commit.MUTANTS.items()}, problems
        )
    rpc = load("test/transport/rpc_mutants.py")
    check(
        "test/transport/rpc_mutants.py",
        {n: edits_of(v, rpc.PATH) for n, v in rpc.MUTANTS.items()},
        problems,
    )
    faultfs = load("test/faultfs_mutants.py")
    check(
        "test/faultfs_mutants.py",
        {
            n: [
                ("include/consensus/" + h, c, s, r)
                for h, c, s, r in (v if isinstance(v, list) else [v])
            ]
            for n, v in faultfs.MUTANTS.items()
        },
        problems,
    )
    with tempfile.TemporaryDirectory() as scratch:
        dns = subprocess.run(
            ["bash", str(TRANSPORT / "dns_mutants.sh"), "--check", scratch],
            capture_output=True,
            check=False,
            text=True,
        )
    problems += [
        f"test/transport/dns_mutants.sh: {line}"
        for line in dns.stdout.splitlines() + dns.stderr.splitlines()
        if dns.returncode and line
    ]
    listed = {
        p.relative_to(ROOT).as_posix()
        for pattern in (
            "test/*mutants*",
            "test/transport/*mutants*",
            "test/transport/mutant_commit.py",
        )
        for p in ROOT.glob(pattern)
    }
    for extra in sorted(listed - set(COMMIT_FAMILY + OTHERS)):
        problems.append(f"{extra}: not checked by test/mutants_apply_test.py")
    if problems:
        sys.exit("\n".join(problems))
    print("every mutant applies")


if __name__ == "__main__":
    main()

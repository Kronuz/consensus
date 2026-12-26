#!/usr/bin/env python3
"""Prints every class or struct body over LIMIT lines (default 400) in the repository's C++ files,
and fails when one is over 1,000 (docs/dev/splits.md):  docs/dev/class_sizes.py [LIMIT]"""
import pathlib, re, sys

limit = int(sys.argv[1]) if len(sys.argv) > 1 else 400
over = 0
for p in sorted(q for q in pathlib.Path(".").rglob("*") if q.suffix in (".h", ".cc") and not q.parts[0].startswith("build")):
    lines = p.read_text(errors="replace").split("\n")
    for i, line in enumerate(lines):
        m = re.match(r"^(\s*)(?:template\s*<.*>\s*)?(?:class|struct)\s+\w+[^;]*\{\s*(//.*)?$", line)
        if not m:
            continue
        end = next((j for j in range(i + 1, len(lines)) if re.match(re.escape(m.group(1)) + r"\}[^,)]*;", lines[j])), None)
        if end is not None and end - i > limit:
            print(f"{end - i:5} {p}:{i + 1} {line.strip()[:60]}")
            over += end - i > 1000
print(f"class bodies over 1,000 lines: {over}")
sys.exit(1 if over else 0)

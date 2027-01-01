"""Copy the canonical participant skill into the package data.

``python scripts/sync_skill.py`` refreshes ``src/sessionweave/_data/`` from
``skills/sessionweave-participant/`` and deletes references that no longer
exist; ``--check`` writes nothing and exits 1 on a difference.
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SOURCE = ROOT / "skills" / "sessionweave-participant"
DATA = ROOT / "src" / "sessionweave" / "_data"


def main(argv: list[str], *, source: Path = SOURCE, data: Path = DATA) -> int:
    parser = argparse.ArgumentParser(description="Sync the bundled participant skill.")
    parser.add_argument("--check", action="store_true", help="only report differences")
    check = parser.parse_args(argv).check

    wanted = {data / "skill.md": (source / "SKILL.md").read_bytes()}
    for ref in (source / "references").glob("*.md"):
        wanted[data / "skill_references" / ref.name] = ref.read_bytes()
    stale = [p for p in (data / "skill_references").glob("*.md") if p not in wanted]
    changed = [p for p, body in wanted.items() if not p.is_file() or p.read_bytes() != body]

    if check:
        for path in [*changed, *stale]:
            print(f"out of sync: {path}", file=sys.stderr)
        return 1 if changed or stale else 0
    for path in stale:
        path.unlink()
    for path in changed:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(wanted[path])
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

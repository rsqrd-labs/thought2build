"""Decide whether a PR changes prompt content and needs live generation."""

from __future__ import annotations

import re
import subprocess
import sys
from datetime import date

BASE = "backend/prompts/base.py"
PLAN = "backend/prompts/plan.py"
POLICY = "backend/services/pipeline/tech_safety_policy.json"
_FIELDS = {
    BASE: rb'^ASDD_PROMPT_VERSION = "asdd-v(\d+\.\d+\.\d+)"$',
    PLAN: rb'^DENYLIST_LAST_REVIEWED = "(\d{4}-\d{2}-\d{2})"$',
    POLICY: rb'^  "last_reviewed": "(\d{4}-\d{2}-\d{2})",$',
}


def review_metadata_only(changes: dict[str, tuple[bytes, bytes]]) -> bool:
    """Require both review dates and the version bump, with all other bytes equal."""
    if changes.keys() != _FIELDS.keys():
        return False
    values = {}
    for path, pattern in _FIELDS.items():
        before, after = changes[path]
        old = re.findall(pattern, before, re.MULTILINE)
        new = re.findall(pattern, after, re.MULTILINE)
        if len(old) != 1 or len(new) != 1 or old == new:
            return False
        # Replace only the known assignment, never a matching literal in a prompt.
        expected = re.sub(
            pattern,
            lambda m: m[0].replace(old[0], new[0]),
            before,
            flags=re.MULTILINE,
        )
        if expected != after:
            return False
        values[path] = (old[0], new[0])
    if values[PLAN] != values[POLICY]:
        return False
    try:
        previous, current = (date.fromisoformat(v.decode()) for v in values[PLAN])
    except ValueError:
        return False
    old_version, new_version = (tuple(map(int, v.split(b"."))) for v in values[BASE])
    return current > previous and new_version > old_version


def needs_generation(base: str) -> bool:
    if not base:  # Manual runs always collect live evidence.
        return True
    diff = ["git", "diff", "--no-renames", "--name-only", "-z", base, "HEAD"]
    paths = (
        subprocess.check_output([*diff, "--", "backend/prompts/", POLICY])
        .decode()
        .split("\0")[:-1]
    )
    if not paths:
        return False
    if set(paths) != _FIELDS.keys():
        return True
    changes = {
        path: (
            subprocess.check_output(["git", "show", f"{base}:{path}"]),
            subprocess.check_output(["git", "show", f"HEAD:{path}"]),
        )
        for path in paths
    }
    if review_metadata_only(changes):
        print(
            "Verified synchronized review metadata. Prompt and policy content match the base.",
            file=sys.stderr,
        )
        return False
    return True


if __name__ == "__main__":
    print("changed=true" if needs_generation(sys.argv[1]) else "changed=false")

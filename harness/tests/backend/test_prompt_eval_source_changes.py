from __future__ import annotations

import sys
from pathlib import Path

import pytest

HARNESS_ROOT = Path(__file__).resolve().parents[2]
if str(HARNESS_ROOT) not in sys.path:
    sys.path.insert(0, str(HARNESS_ROOT))

from prompt_eval.source_changes import (  # noqa: E402
    BASE,
    PLAN,
    POLICY,
    needs_generation,
    review_metadata_only,
)


@pytest.fixture
def review():
    return {
        BASE: (
            b'ASDD_PROMPT_VERSION = "asdd-v2.12.0"\n',
            b'ASDD_PROMPT_VERSION = "asdd-v2.12.1"\n',
        ),
        PLAN: (
            b'DENYLIST_LAST_REVIEWED = "2026-09-06"\nSYSTEM_PROMPT = "text"\n',
            b'DENYLIST_LAST_REVIEWED = "2026-12-15"\nSYSTEM_PROMPT = "text"\n',
        ),
        POLICY: (
            b'  "last_reviewed": "2026-09-06",\n  "max_age_days": 30\n',
            b'  "last_reviewed": "2026-12-15",\n  "max_age_days": 30\n',
        ),
    }


def test_only_synchronized_metadata_is_exempt(review):
    assert review_metadata_only(review)
    assert needs_generation("")
    del review[PLAN]
    assert not review_metadata_only(review)


@pytest.mark.parametrize("path", [BASE, PLAN, POLICY, "backend/prompts/tasks.py"])
def test_any_additional_source_or_policy_edit_requires_live_evidence(review, path):
    before, after = review.get(path, (b"", b""))
    review[path] = (before, after + b"additional content\n")
    assert not review_metadata_only(review)


def test_mismatched_dates_require_live_evidence(review):
    before, after = review[PLAN]
    review[PLAN] = (before, after.replace(b"12-15", b"12-16"))
    assert not review_metadata_only(review)


@pytest.mark.parametrize(
    ("path", "old", "new"),
    [
        (BASE, b"2.12.1", b"2.11.1"),
        (PLAN, b"text", b"updated"),
        (POLICY, b"30", b"90"),
    ],
)
def test_content_changes_or_version_rollback_need_live_evidence(review, path, old, new):
    before, after = review[path]
    review[path] = (before, after.replace(old, new))
    assert not review_metadata_only(review)

"""Tests for the UTC helpers in jarvis.py.

These tests describe the behavior expected AFTER patches/utc-fixes.patch is
applied to jarvis.py; the epoch-millisecond, bool and lowercase-z cases fail
against the unpatched code.

Run from the repo root:
    pip install pytest
    pytest tests/test_time.py
"""

import os
import sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from jarvis import safe_utc, to_utc  # noqa: E402

EXPECTED = "2024-01-01T00:00:00+00:00"


@pytest.mark.parametrize(
    "value, expected",
    [
        ("2024-01-01T00:00:00Z", EXPECTED),
        ("2024-01-01T00:00:00z", EXPECTED),
        ("2024-01-01T00:00:00", EXPECTED),
        ("2024-01-01T05:00:00-05:00", "2024-01-01T10:00:00+00:00"),
        ("  2024-01-01T00:00:00Z  ", EXPECTED),
    ],
)
def test_to_utc(value, expected):
    assert to_utc(value) == expected


def test_to_utc_rejects_garbage():
    with pytest.raises(ValueError):
        to_utc("not a date")


@pytest.mark.parametrize(
    "value, expected",
    [
        (1704067200, EXPECTED),
        (1704067200.0, EXPECTED),
        (1704067200000, EXPECTED),
        (1704067200000.0, EXPECTED),
        ("2024-01-01T00:00:00Z", EXPECTED),
        ("Mon, 01 Jan 2024 00:00:00 GMT", EXPECTED),
        (None, None),
        ("", None),
        ("not a date", None),
        (True, None),
        (False, None),
    ],
)
def test_safe_utc(value, expected):
    assert safe_utc(value) == expected

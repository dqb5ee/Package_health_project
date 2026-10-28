"""Tests for Task 1's choice of which PRs need review calls."""

from datetime import UTC, datetime

from main import prs_needing_reviews
from pipeline.github import write_page


def test_reviews_only_for_window_prs_updated_since_cutoff(tmp_path):
    prs = [
        {"number": 1, "created_at": "2025-01-01T00:00:00Z", "updated_at": "2026-10-27T00:00:00Z"},
        {"number": 2, "created_at": "2025-01-01T00:00:00Z", "updated_at": "2026-10-01T00:00:00Z"},
        {"number": 3, "created_at": "2023-06-01T00:00:00Z", "updated_at": "2026-10-27T00:00:00Z"},
    ]
    write_page(tmp_path / "page_0001.json", {"data": prs})
    cutoff = datetime(2026, 10, 25, tzinfo=UTC)
    # 2 is too old an update; 3 was created before the window
    assert prs_needing_reviews(tmp_path, cutoff) == [1]

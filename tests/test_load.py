"""Tests for pipeline.load using small fake landing files."""

import logging

import duckdb
import pytest

from pipeline.github import write_page
from pipeline.load import load_all
from pipeline.state import read_watermarks

LOGGER = logging.getLogger("test")


def land(raw_dir, endpoint, page, records, fetched_at="2026-10-01T00:00:00Z", repo="o/r"):
    path = raw_dir / repo.replace("/", "__") / endpoint / f"page_{page:04d}.json"
    write_page(
        path,
        {
            "repo": repo,
            "endpoint": endpoint,
            "url": f"https://example/{endpoint}?page={page}",
            "page": page,
            "fetched_at": fetched_at,
            "next_url": None,
            "data": records,
        },
    )


def pr(number, updated_at="2025-01-01T00:00:00Z", title="t"):
    return {"number": number, "updated_at": updated_at, "title": title}


def table(db_path, sql):
    with duckdb.connect(str(db_path), read_only=True) as con:
        return con.execute(sql).fetchall()


@pytest.fixture
def raw_dir(tmp_path):
    raw = tmp_path / "raw"
    land(raw, "pulls", 1, [pr(1), pr(2)])
    land(raw, "pulls", 2, [pr(3)])
    land(
        raw,
        "commits",
        1,
        [{"sha": "abc", "commit": {"committer": {"date": "2025-02-01T00:00:00Z"}}}],
    )
    return raw


def test_one_row_per_record_with_relative_source_file(tmp_path, raw_dir):
    counts = load_all(tmp_path / "db.duckdb", raw_dir, tmp_path, LOGGER)
    assert counts == {
        "raw_commits": 1,
        "raw_pull_requests": 3,
        "raw_pr_reviews": 0,
        "raw_releases": 0,
    }
    assert table(tmp_path / "db.duckdb", "select source_file from raw_commits") == [
        ("raw/o__r/commits/page_0001.json",)
    ]


def test_loading_twice_gives_identical_counts(tmp_path, raw_dir):
    first = load_all(tmp_path / "db.duckdb", raw_dir, tmp_path, LOGGER)
    second = load_all(tmp_path / "db.duckdb", raw_dir, tmp_path, LOGGER)
    assert first == second


def test_duplicate_record_keeps_most_recently_fetched_copy(tmp_path, raw_dir):
    land(raw_dir, "pulls", 3, [pr(1, title="newer")], fetched_at="2026-10-02T00:00:00Z")
    load_all(tmp_path / "db.duckdb", raw_dir, tmp_path, LOGGER)
    rows = table(
        tmp_path / "db.duckdb",
        "select payload ->> 'title' from raw_pull_requests where id = 1",
    )
    assert rows == [("newer",)]


def test_incremental_load_upserts_into_existing_rows(tmp_path, raw_dir):
    db = tmp_path / "db.duckdb"
    load_all(db, raw_dir, tmp_path, LOGGER)
    new_raw = tmp_path / "raw2"  # a later run lands only changed records
    land(new_raw, "pulls", 1, [pr(3, updated_at="2026-03-01T00:00:00Z"), pr(4)])
    counts = load_all(db, new_raw, tmp_path, LOGGER)
    assert counts["raw_pull_requests"] == 4
    watermark = read_watermarks(db)[("o/r", "pulls")]
    assert watermark.isoformat() == "2026-03-01T00:00:00+00:00"


def test_failed_load_rolls_back_everything(tmp_path, raw_dir):
    db = tmp_path / "db.duckdb"
    load_all(db, raw_dir, tmp_path, LOGGER)
    land(raw_dir, "pulls", 3, [pr(5)])
    land(raw_dir, "releases", 1, [{"tag_name": "v1"}])  # no id -> NOT NULL violation
    with pytest.raises(duckdb.Error):
        load_all(db, raw_dir, tmp_path, LOGGER)
    # PR 5 was upserted before releases failed, but the rollback removed it
    assert table(db, "select count(*) from raw_pull_requests") == [(3,)]

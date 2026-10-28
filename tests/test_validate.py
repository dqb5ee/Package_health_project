"""Tests for Task 4's completeness checks on a tiny hand-built database."""

import logging
from datetime import UTC, datetime

import duckdb
import pandas as pd
import pytest

import pipeline.validate as validate
from pipeline.github import write_page
from pipeline.load import create_tables
from pipeline.validate import (
    ValidationError,
    check_files_in_raw,
    check_monthly_commits,
    check_raw_vs_staging,
    run_validation,
)

LOGGER = logging.getLogger("test")


def land(raw_dir, endpoint, records, repo="o/r"):
    write_page(
        raw_dir / repo.replace("/", "__") / endpoint / "page_0001.json",
        {"repo": repo, "endpoint": endpoint, "data": records},
    )


@pytest.fixture
def con():
    """Raw tables with one PR and two reviews (one PENDING), staging to match."""
    con = duckdb.connect()
    create_tables(con)
    con.execute("""insert into raw_pull_requests values
        ('o/r', 1, null, now()::timestamp, 'f', '{"number": 1}')""")
    con.execute("""insert into raw_pr_reviews values
        ('o/r', 10, null, now()::timestamp, 'f', '{"id": 10, "state": "APPROVED"}'),
        ('o/r', 11, null, now()::timestamp, 'f', '{"id": 11, "state": "PENDING"}')""")
    con.execute("create table stg_commits as select 1 as x where false")
    con.execute("create table stg_pull_requests as select 1 as pr_number")
    con.execute("create table stg_pr_reviews as select 10 as review_id")  # PENDING dropped
    con.execute("create table stg_releases as select 1 as x where false")
    con.execute("""create table mart_repo_monthly as select * from (values
        ('o/r', date '2026-09-01', 5, false),
        ('o/r', date '2026-10-01', 0, true)) as t(repo, month, commits, is_partial_month)""")
    return con


def test_landed_records_present_in_raw_pass(con, tmp_path):
    land(tmp_path, "pulls", [{"number": 1}])
    assert check_files_in_raw(con, tmp_path, LOGGER) == []


def test_landed_record_missing_from_raw_fails(con, tmp_path):
    land(tmp_path, "pulls", [{"number": 1}, {"number": 2}])
    failures = check_files_in_raw(con, tmp_path, LOGGER)
    assert len(failures) == 1 and "e.g. 2" in failures[0]


def test_staging_may_drop_only_pending_reviews(con):
    assert check_raw_vs_staging(con, LOGGER) == []
    con.execute("delete from stg_pr_reviews")  # an approved review went missing
    assert check_raw_vs_staging(con, LOGGER) == [
        "raw_pr_reviews (1 expected) vs stg_pr_reviews (0)"
    ]


def test_empty_complete_month_fails_but_partial_month_is_exempt(con):
    assert check_monthly_commits(con, LOGGER) == []  # October is partial and empty
    con.execute("update mart_repo_monthly set commits = 0 where month = date '2026-09-01'")
    assert check_monthly_commits(con, LOGGER) == ["o/r has no commits in 2026-09"]


def test_run_validation_raises_on_any_failure(con, tmp_path):
    land(tmp_path, "pulls", [{"number": 99}])
    with pytest.raises(ValidationError, match="1 completeness check"):
        run_validation(con, tmp_path, datetime(2024, 1, 1, tzinfo=UTC), LOGGER)


def test_empty_month_warns_without_failing(con, tmp_path, monkeypatch, caplog):
    # Skip the outlier and statistics steps, which need the full dbt marts
    for name in ("merge_outliers", "weekly_commit_outliers", "descriptive_stats"):
        monkeypatch.setattr(validate, name, lambda *args: pd.DataFrame())
    con.execute("update mart_repo_monthly set commits = 0 where month = date '2026-09-01'")

    with caplog.at_level(logging.WARNING):
        report = run_validation(con, tmp_path, datetime(2024, 1, 1, tzinfo=UTC), LOGGER)

    assert report["empty_commit_months"] == ["o/r has no commits in 2026-09"]
    assert "o/r has no commits in 2026-09" in caplog.text

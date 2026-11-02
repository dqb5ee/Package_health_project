"""Task 4 helpers: end-to-end completeness checks, outlier scans, and statistics.

Plain Python and SQL against packages.duckdb and the landed JSON files; no dbt.
Durations come from the dbt marts and are never recomputed here.
"""

import json
import logging
from collections import defaultdict
from datetime import datetime
from pathlib import Path

import duckdb
import pandas as pd

from pipeline.graphql import graphql_records
from pipeline.load import ENDPOINTS

Logger = logging.Logger | logging.LoggerAdapter

MERGE_CUTOFF_DAYS = 365  # a PR merged more than a year after it was opened
WEEKLY_IQR_K = 3.0  # Tukey's "far out" fence: Q3 + 3 * IQR

OUTLIER_DECISION = (
    "Outlier treatment: KEEP all flagged records (no capping or dropping). They are real "
    "events, not errors: impossible dates are already rejected by the dbt singular tests, "
    "and the flagged weeks are human commits (see bot_commits). Slow merges are evidence "
    "about health, so dropping them would flatter the repos that have them. Scoring uses "
    "medians and shares, which these records barely move (see the with/without tables); "
    "capping would also distort the reported 90th percentiles."
)

# raw table -> staging model, and the raw rows staging drops on purpose
STAGING = {
    "raw_commits": ("stg_commits", "false"),
    "raw_pull_requests": ("stg_pull_requests", "false"),
    "raw_pr_reviews": (
        "stg_pr_reviews",
        "coalesce(payload ->> '$.state', 'PENDING') = 'PENDING'",  # unsubmitted drafts
    ),
    "raw_releases": (
        "stg_releases",
        "coalesce(cast(payload ->> '$.draft' as boolean), true)",  # unpublished drafts
    ),
}


class ValidationError(Exception):
    """The pipeline lost or mangled data between stages."""


def query_df(con: duckdb.DuckDBPyConnection, sql: str, params: list | None = None) -> pd.DataFrame:
    return pd.DataFrame(con.execute(sql, params or []).fetchnumpy())


def log_table(logger: Logger, title: str, df: pd.DataFrame) -> None:
    logger.info("%s\n%s", title, df.to_string(index=False) if len(df) else "  (none)")


# --- completeness ------------------------------------------------------------


def landed_ids(raw_dir: Path) -> dict[tuple[str, str], set[str]]:
    """Distinct record ids per (repo, endpoint) in the landed JSON files, REST and GraphQL."""
    ids = defaultdict(set)
    graphql = graphql_records(raw_dir)  # GraphQL pages, already in REST record shape
    for endpoint, (_, key, _, _) in ENDPOINTS.items():
        for path in raw_dir.glob(f"*/{endpoint}/*.json"):
            landed = json.loads(path.read_text())
            ids[(landed["repo"], endpoint)].update(str(r[key]) for r in landed["data"])
        for record in graphql.get(endpoint, []):
            ids[(record["repo"], endpoint)].add(str(record["payload"][key]))
    return ids


def check_files_in_raw(con: duckdb.DuckDBPyConnection, raw_dir: Path, logger: Logger) -> list[str]:
    """Every (repo, id) in data/raw must be in its raw table."""
    failures = []
    for (repo, endpoint), file_ids in sorted(landed_ids(raw_dir).items()):
        table = ENDPOINTS[endpoint][0]
        rows = con.execute(f"select cast(id as varchar) from {table} where repo = ?", [repo])
        missing = file_ids - {r[0] for r in rows.fetchall()}
        logger.info(
            "files -> %s: %s %s distinct ids in files, %s missing",
            table,
            repo,
            f"{len(file_ids):,}",
            len(missing),
        )
        if missing:
            examples = ", ".join(sorted(missing)[:5])
            failures.append(
                f"{len(missing)} {repo} {endpoint} ids not in {table} (e.g. {examples})"
            )
    return failures


def check_raw_vs_staging(con: duckdb.DuckDBPyConnection, logger: Logger) -> list[str]:
    """Raw rows minus the rows staging drops on purpose must equal staging rows."""
    failures = []
    for raw, (stg, dropped_if) in STAGING.items():
        raw_n, dropped = con.execute(
            f"select count(*), count(*) filter (where {dropped_if}) from {raw}"
        ).fetchone()
        stg_n = con.execute(f"select count(*) from {stg}").fetchone()[0]
        logger.info(
            "%s %s rows - %s dropped by design = %s; %s has %s",
            raw,
            f"{raw_n:,}",
            dropped,
            f"{raw_n - dropped:,}",
            stg,
            f"{stg_n:,}",
        )
        if raw_n - dropped != stg_n:
            failures.append(f"{raw} ({raw_n - dropped:,} expected) vs {stg} ({stg_n:,})")
    return failures


def check_monthly_commits(con: duckdb.DuckDBPyConnection, logger: Logger) -> list[str]:
    """Complete months (the run month is exempt) in which a repo has no commits.

    These are warnings, not failures: Task 1 always paginates to the last page,
    so an empty complete month means GitHub returned no commits, i.e. the repo
    was genuinely inactive, not that data was lost. The data-loss checks above
    (files -> raw, raw -> staging) still fail the flow.
    """
    empty = con.execute(
        """select repo, strftime(month, '%Y-%m') from mart_repo_monthly
           where not is_partial_month and commits = 0 order by repo, month"""
    ).fetchall()
    n_months = con.execute(
        "select count(distinct month) from mart_repo_monthly where not is_partial_month"
    ).fetchone()[0]
    logger.info(
        "Complete months checked per repo: %s; months with no commits: %s", n_months, len(empty)
    )
    return [f"{repo} has no commits in {month}" for repo, month in empty]


# --- outliers ----------------------------------------------------------------


def merge_outliers(con: duckdb.DuckDBPyConnection, logger: Logger) -> pd.DataFrame:
    """PRs merged more than MERGE_CUTOFF_DAYS after opening, and their effect on stats."""
    cutoff_hours = MERGE_CUTOFF_DAYS * 24
    flagged = query_df(
        con,
        """select repo, pr_number,
                  cast(created_at as date)   as created,
                  cast(merged_at as date)    as merged,
                  round(hours_to_merge / 24) as days_to_merge
           from fct_pull_requests where hours_to_merge > ?
           order by hours_to_merge desc""",
        [cutoff_hours],
    )
    impact = query_df(
        con,
        """select repo,
                  round(median(hours_to_merge), 1) as median_h_all,
                  round(median(hours_to_merge) filter (where hours_to_merge <= ?), 1)
                      as median_h_without,
                  round(quantile_cont(hours_to_merge, 0.9), 0) as p90_h_all,
                  round(quantile_cont(hours_to_merge, 0.9) filter (where hours_to_merge <= ?), 0)
                      as p90_h_without
           from fct_pull_requests where is_merged group by repo order by repo""",
        [cutoff_hours, cutoff_hours],
    )
    log_table(
        logger,
        f"Time-to-merge outliers (cutoff: merged > {MERGE_CUTOFF_DAYS} days after opening):",
        flagged,
    )
    log_table(logger, "Effect of those outliers on merge-time statistics (hours):", impact)
    return flagged


def weekly_commit_outliers(
    con: duckdb.DuckDBPyConnection, window_start: datetime, logger: Logger
) -> pd.DataFrame:
    """Weeks above each repo's Q3 + k*IQR of weekly commits, with bot share and effect."""
    weekly = """
        with weeks as (
            select cast(week as date) as week
            from generate_series(
                date_trunc('week', cast(? as timestamptz)),
                date_trunc('week', (select max(committed_at) from stg_commits)),
                interval 7 days) as t(week)
        ),
        counts as (
            select repo, cast(date_trunc('week', committed_at) as date) as week,
                   count(*) as commits, cast(sum(is_bot::int) as integer) as bot_commits,
                   count(distinct author_login) as authors
            from stg_commits group by all
        ),
        -- zero-commit weeks count too, so the quartiles reflect quiet weeks
        filled as (
            select r.repo, w.week, coalesce(c.commits, 0) as commits,
                   coalesce(c.bot_commits, 0) as bot_commits, coalesce(c.authors, 0) as authors
            from (select distinct repo from stg_commits) as r
            cross join weeks as w
            left join counts as c on c.repo = r.repo and c.week = w.week
        ),
        fences as (
            select repo,
                   quantile_cont(commits, 0.75)
                   + ? * (quantile_cont(commits, 0.75) - quantile_cont(commits, 0.25)) as fence
            from filled group by repo
        )
        select f.*, round(fe.fence, 1) as fence
        from filled as f join fences as fe using (repo)"""
    params = [window_start, WEEKLY_IQR_K]
    flagged = query_df(
        con,
        f"""select repo, week, commits, bot_commits, authors, fence
            from ({weekly}) where commits > fence order by repo, week""",
        params,
    )
    impact = query_df(
        con,
        f"""select w.repo, round(h.commits_per_week, 2) as per_week_all,
                   round(h.commits_per_week * sum(commits) filter (where commits <= fence)
                         / sum(commits), 2) as per_week_without
            from ({weekly}) as w join mart_health_inputs as h using (repo)
            group by w.repo, h.commits_per_week order by w.repo""",
        params,
    )
    log_table(
        logger,
        f"Weekly-commit outliers (cutoff: weekly commits > Q3 + {WEEKLY_IQR_K:g} x IQR per repo):",
        flagged,
    )
    log_table(logger, "Effect of those weeks on commits_per_week:", impact)
    return flagged


# --- descriptive statistics --------------------------------------------------


def descriptive_stats(con: duckdb.DuckDBPyConnection, logger: Logger) -> pd.DataFrame:
    """Per repo: median and p90 of review and merge times, commit and release rates."""
    stats = query_df(
        con,
        """select p.repo,
                  count(*)                                                    as prs,
                  round(median(hours_to_first_review), 1)                     as review_h_median,
                  round(quantile_cont(hours_to_first_review, 0.9), 1)         as review_h_p90,
                  round(median(hours_to_merge), 1)                            as merge_h_median,
                  round(quantile_cont(hours_to_merge, 0.9), 1)                as merge_h_p90,
                  round(any_value(h.commits_per_week), 2)                     as commits_per_week,
                  round(any_value(h.releases_per_year), 2)                    as releases_per_year
           from fct_pull_requests as p
           join mart_health_inputs as h using (repo)
           group by p.repo order by p.repo""",
    )
    log_table(
        logger,
        "Descriptive statistics (hours; medians and 90th percentiles because durations are"
        " right-skewed; unreviewed and unmerged PRs are excluded from their duration):",
        stats,
    )
    return stats


# --- entry point -------------------------------------------------------------


def run_validation(
    con: duckdb.DuckDBPyConnection, raw_dir: Path, window_start: datetime, logger: Logger
) -> dict:
    """Run every check; raise ValidationError on data loss before describing data."""
    failures = check_files_in_raw(con, raw_dir, logger) + check_raw_vs_staging(con, logger)
    if failures:
        for failure in failures:
            logger.error("Completeness check failed: %s", failure)
        raise ValidationError(
            f"{len(failures)} completeness check(s) failed: " + "; ".join(failures)
        )
    logger.info("Data-loss checks passed: files -> raw tables -> staging models reconcile")

    empty_months = check_monthly_commits(con, logger)
    for empty in empty_months:
        logger.warning(
            "WARNING: %s. Not failing the flow: an empty complete month means the repo was"
            " inactive (GitHub returned no commits), not that data was lost.",
            empty,
        )
    if not empty_months:
        logger.info("Every repo has commits in every complete month")

    n_merge = len(merge_outliers(con, logger))
    n_weekly = len(weekly_commit_outliers(con, window_start, logger))
    logger.info(OUTLIER_DECISION)
    return {
        "empty_commit_months": empty_months,
        "merge_outliers": n_merge,
        "weekly_commit_outliers": n_weekly,
        "stats": descriptive_stats(con, logger).to_dict(orient="records"),
    }

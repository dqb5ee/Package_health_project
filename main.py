"""Open Source Package Health pipeline: GitHub -> JSON -> DuckDB -> dbt -> score -> plots."""

import json
import os
import shutil
import time
from collections import Counter
from datetime import UTC, datetime, timedelta
from pathlib import Path

import duckdb
from dbt.adapters.duckdb.connections import DuckDBConnectionManager
from prefect import flow, task, unmapped
from prefect.blocks.system import Secret
from prefect.cache_policies import NO_CACHE
from prefect.settings import PREFECT_API_URL
from prefect_dbt import PrefectDbtRunner, PrefectDbtSettings

from pipeline.github import (
    API_URL,
    PER_PAGE,
    GitHubClient,
    TransientHTTPError,
    fetch_paginated,
)
from pipeline.graphql import fetch_pulls_and_reviews
from pipeline.load import load_all
from pipeline.logs import task_logger
from pipeline.plots import make_plots
from pipeline.scoring import run_scoring
from pipeline.state import read_watermarks
from pipeline.validate import run_validation

# --- configuration -----------------------------------------------------------

PROJECT_DIR = Path(__file__).resolve().parent
# PIPELINE_DATA_DIR points a dev run at a separate folder holding raw/, its own
# database, and its own plots/, so it never touches the committed plots
DEV_DATA_DIR = os.environ.get("PIPELINE_DATA_DIR")
RAW_DIR = Path(DEV_DATA_DIR) / "raw" if DEV_DATA_DIR else PROJECT_DIR / "data" / "raw"
DB_PATH = (
    Path(DEV_DATA_DIR) / "packages.duckdb" if DEV_DATA_DIR else PROJECT_DIR / "packages.duckdb"
)
LOADED_MARKER = RAW_DIR / "_LOADED"
PLOTS_DIR = Path(DEV_DATA_DIR) / "plots" if DEV_DATA_DIR else PROJECT_DIR / "plots"
DBT_LOG_DIR = PROJECT_DIR / "logs" / "dbt"

# Package set B. PIPELINE_REPOS / PIPELINE_START override these for small dev runs.
DEFAULT_REPOS = "scikit-learn/scikit-learn,dask/dask,plotly/plotly.py"
REPOS = [r.strip() for r in os.environ.get("PIPELINE_REPOS", DEFAULT_REPOS).split(",")]
WINDOW_START = datetime.fromisoformat(os.environ.get("PIPELINE_START", "2024-01-01")).replace(
    tzinfo=UTC
)
# Re-read commits from a few days before their watermark: commits are dated when
# written, not when merged, so a late-merged commit can predate the previous run.
# PR updated_at is exact, so PRs need no overlap.
COMMIT_OVERLAP = timedelta(days=3)

SECRET_BLOCK = "dqb5ee-pat"  # Prefect Secret block used by the deployment

# How Task 1 fetches PRs and reviews: "rest" (default) or "graphql" (extended item;
# one GraphQL query returns 100 PRs with their reviews). Commits and releases are REST.
INGESTION = os.environ.get("PIPELINE_INGESTION", "rest").lower()
if INGESTION not in ("rest", "graphql"):
    raise ValueError(f"PIPELINE_INGESTION must be 'rest' or 'graphql', not {INGESTION!r}")


def get_github_token() -> str:
    """Read the GitHub PAT from $GH_PAT, falling back to the Prefect Secret block."""
    token = os.environ.get("GH_PAT")
    if token:
        return token
    try:
        return Secret.load(SECRET_BLOCK).get()
    except ValueError as exc:
        raise RuntimeError(
            f"No GitHub token: set GH_PAT or create the Prefect Secret block '{SECRET_BLOCK}'"
        ) from exc


def repo_dir(repo: str) -> Path:
    return RAW_DIR / repo.replace("/", "__")


def iso(ts: datetime) -> str:
    return ts.strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_ts(value: str) -> datetime:
    return datetime.fromisoformat(value)


# --- Task 1: extract ---------------------------------------------------------


def is_transient(task, task_run, state) -> bool:
    """Prefect retry condition: retry only errors a later attempt can fix."""
    return isinstance(state.result(raise_on_failure=False), TransientHTTPError)


# Retrying a fetch task is cheap: pages already on disk are skipped, so a retry
# resumes from the page that failed. NO_CACHE because the client isn't hashable.
FETCH_RETRIES = {
    "retries": 3,
    "retry_delay_seconds": [30, 120, 300],
    "retry_jitter_factor": 0.2,
    "retry_condition_fn": is_transient,
    "cache_policy": NO_CACHE,
}


def log_summary(repo: str, endpoint: str, summary: dict) -> None:
    task_logger("extract").info(
        "%s %s: %s records in %s pages (%s fetched, %s already on disk)",
        repo,
        endpoint,
        f"{summary['records']:,}",
        summary["pages"],
        summary["fetched"],
        summary["skipped"],
    )


@task(**FETCH_RETRIES)
def fetch_endpoint(
    client: GitHubClient,
    repo: str,
    endpoint: str,
    url: str,
    stop_before: datetime | None = None,
) -> dict:
    """Fetch every page of one endpoint for one repo."""
    stop = None
    if stop_before:
        # PRs arrive newest-updated first; once a page ends before the cutoff, so does the rest
        def stop(records: list) -> bool:
            return bool(records) and parse_ts(records[-1]["updated_at"]) < stop_before

    summary = fetch_paginated(client, repo, endpoint, url, repo_dir(repo) / endpoint, stop=stop)
    log_summary(repo, endpoint, summary)
    return summary


def prs_needing_reviews(pulls_dir: Path, updated_since: datetime) -> list[int]:
    """Landed PRs created in the window and updated on or after `updated_since`.

    A PR page can reach past the incremental cutoff (pages hold 100 PRs), so the
    updated_at filter keeps review calls to new or updated PRs only. A new review
    bumps its PR's updated_at, so no review is missed.
    """
    numbers = set()
    for path in sorted(pulls_dir.glob("page_*.json")):
        for pr in json.loads(path.read_text())["data"]:
            created, updated = parse_ts(pr["created_at"]), parse_ts(pr["updated_at"])
            if created >= WINDOW_START and updated >= updated_since:
                numbers.add(pr["number"])
    return sorted(numbers)


@task(**FETCH_RETRIES)
def fetch_reviews(client: GitHubClient, repo: str, updated_since: datetime) -> dict:
    """Fetch reviews for landed PRs created in the window (merged or not) and updated
    since the last load."""
    logger = task_logger("extract")
    numbers = prs_needing_reviews(repo_dir(repo) / "pulls", updated_since)
    logger.info(
        "%s: fetching reviews for %s PRs created since %s and updated since %s",
        repo,
        len(numbers),
        WINDOW_START.date(),
        iso(updated_since),
    )
    totals = Counter()
    for i, number in enumerate(numbers, start=1):
        url = f"{API_URL}/repos/{repo}/pulls/{number}/reviews?per_page={PER_PAGE}"
        out_dir = repo_dir(repo) / "reviews"
        totals.update(
            fetch_paginated(client, repo, "reviews", url, out_dir, prefix=f"pr_{number}_")
        )
        if i % 500 == 0:
            logger.info("%s reviews: %s/%s PRs done", repo, i, len(numbers))
    summary = {key: totals[key] for key in ("pages", "records", "fetched", "skipped")}
    log_summary(repo, "reviews", summary)
    return summary


@task(**FETCH_RETRIES)
def fetch_graphql(gql: GitHubClient, repo: str, pulls_since: datetime) -> dict:
    """PRs updated since the cutoff, with all their reviews, via GraphQL."""
    summaries = fetch_pulls_and_reviews(gql, repo, repo_dir(repo), pulls_since)
    for endpoint, summary in summaries.items():
        log_summary(repo, f"{endpoint} (GraphQL)", summary)
    return summaries


@task(cache_policy=NO_CACHE)
def extract_repo(
    client: GitHubClient,
    gql: GitHubClient | None,
    repo: str,
    commits_since: datetime,
    pulls_since: datetime,
) -> dict:
    """Task 1 for one repo: commits, PRs, their reviews, and releases. Repos run in
    parallel (see fetch_in_parallel) and share one client, so one rate limiter.
    With PIPELINE_INGESTION=graphql, PRs and reviews come from `gql` instead."""
    logger = task_logger("extract")
    base = f"{API_URL}/repos/{repo}"
    logger.info(
        "%s: commits since %s, PRs updated since %s", repo, iso(commits_since), iso(pulls_since)
    )
    summaries = {
        f"{repo} commits": fetch_endpoint(
            client,
            repo,
            "commits",
            f"{base}/commits?since={iso(commits_since)}&per_page={PER_PAGE}",
        ),
    }
    if gql is not None:
        for endpoint, summary in fetch_graphql(gql, repo, pulls_since).items():
            summaries[f"{repo} {endpoint}"] = summary
    else:
        summaries[f"{repo} pulls"] = fetch_endpoint(
            client,
            repo,
            "pulls",
            f"{base}/pulls?state=all&sort=updated&direction=desc&per_page={PER_PAGE}",
            stop_before=pulls_since,
        )
        summaries[f"{repo} reviews"] = fetch_reviews(client, repo, pulls_since)
    summaries[f"{repo} releases"] = fetch_endpoint(
        client, repo, "releases", f"{base}/releases?per_page={PER_PAGE}"
    )
    return summaries


def fetch_in_parallel(logger) -> bool:
    """Whether to fetch the repos in parallel: PIPELINE_CONCURRENCY=on|off|auto (default).

    auto is parallel on a real Prefect server. Without one, Prefect runs a temporary
    local server whose SQLite store cannot take concurrent task-run writes (it logs
    "database is locked" errors), so auto fetches the repos one at a time there.
    """
    setting = os.environ.get("PIPELINE_CONCURRENCY", "auto").lower()
    if setting in ("on", "off"):
        parallel = setting == "on"
    else:
        parallel = PREFECT_API_URL.value() is not None
    logger.info(
        "Fetching %s repos %s (PIPELINE_CONCURRENCY=%s%s)",
        len(REPOS),
        "in parallel" if parallel else "one at a time",
        setting,
        "" if parallel or setting == "off" else "; Prefect is on its temporary local server",
    )
    return parallel


@task
def extract() -> dict:
    """Task 1: fetch commits, PRs, reviews, and releases to data/raw/*.json."""
    logger = task_logger("extract")
    if LOADED_MARKER.exists():
        logger.info("Found _LOADED: everything on disk is in DuckDB, so starting fresh")
        shutil.rmtree(RAW_DIR)
    elif RAW_DIR.exists():
        logger.info("No _LOADED marker: resuming, pages already on disk will be skipped")
    else:
        logger.info("No data/raw yet: first run, fetching the full window")

    watermarks = read_watermarks(DB_PATH)

    def start_for(repo: str, endpoint: str, overlap: timedelta = timedelta(0)) -> datetime:
        """Window start on a first run; the last load's watermark (less overlap) after."""
        if (repo, endpoint) not in watermarks:
            return WINDOW_START
        return max(watermarks[(repo, endpoint)] - overlap, WINDOW_START)

    commits_since = [start_for(repo, "commits", COMMIT_OVERLAP) for repo in REPOS]
    pulls_since = [start_for(repo, "pulls") for repo in REPOS]
    # One client for every repo: its shared limiter keeps parallel fetches in budget.
    # GraphQL has its own budget, so it gets its own client (and limiter).
    token = get_github_token()
    client = GitHubClient(token, logger)
    gql = GitHubClient(token, logger) if INGESTION == "graphql" else None
    logger.info("PRs and reviews via %s", "GraphQL" if gql else "REST")
    started = time.monotonic()
    if fetch_in_parallel(logger):
        futures = extract_repo.map(
            unmapped(client), unmapped(gql), REPOS, commits_since, pulls_since
        )
        results = futures.result()  # raises if any repo's fetch failed
    else:
        results = [
            extract_repo(client, gql, repo, commits, pulls)
            for repo, commits, pulls in zip(REPOS, commits_since, pulls_since, strict=True)
        ]
    summaries = {key: summary for result in results for key, summary in result.items()}

    requests = client.requests + (gql.requests if gql else 0)
    if gql:
        logger.info(
            "API odometer: %s requests this run (%s REST + %s GraphQL, %s GraphQL points)",
            f"{requests:,}",
            f"{client.requests:,}",
            f"{gql.requests:,}",
            f"{gql.graphql_points:,}",
        )
    else:
        logger.info("API odometer: %s requests this run", f"{requests:,}")
    logger.info("Extract took %.0f s (%s ingestion)", time.monotonic() - started, INGESTION)
    return {"requests": requests, "endpoints": summaries}


@task
def load() -> dict[str, int]:
    """Task 2: upsert landed JSON into raw_* tables in packages.duckdb."""
    logger = task_logger("load")
    if not RAW_DIR.exists():
        raise RuntimeError(f"{RAW_DIR} does not exist; Task 1 must land files first")
    logger.info("Loading %s into %s", RAW_DIR, DB_PATH.name)
    counts = load_all(DB_PATH, RAW_DIR, PROJECT_DIR, logger)
    # Only reached if every endpoint and _load_state committed
    LOADED_MARKER.touch()
    logger.info(
        "Created %s: the next run starts fresh from the _load_state watermarks",
        LOADED_MARKER.name,
    )
    return counts


def close_dbt_duckdb_connection() -> None:
    """Close the DuckDB connection dbt-duckdb keeps open in this process.

    dbt runs in-process, and dbt-duckdb caches its connection on a class attribute
    after the build; while it is open, Task 4 cannot open the database read-only.
    Its close_all_connections() only drops the reference, so close it explicitly.
    """
    env = DuckDBConnectionManager._ENV
    if env is not None:
        env.close()
    DuckDBConnectionManager.close_all_connections()


@task
def dbt_build() -> dict[str, int]:
    """Task 3: run `dbt build` (staging, facts, marts, tests); fail on any error."""
    logger = task_logger("dbt_build")
    os.environ["DBT_DUCKDB_PATH"] = str(DB_PATH)  # read by profiles.yml
    runner = PrefectDbtRunner(
        settings=PrefectDbtSettings(project_dir=PROJECT_DIR, profiles_dir=PROJECT_DIR)
    )
    args = [
        "build",
        "--vars",
        json.dumps({"window_start": WINDOW_START.date().isoformat()}),
        "--log-path",
        str(DBT_LOG_DIR),  # dbt's own log: logs/dbt/dbt.log
    ]
    logger.info("Running dbt %s", " ".join(args))
    try:
        result = runner.invoke(args)  # raises if any model or test fails
    finally:
        close_dbt_duckdb_connection()

    # Mirror each model and test result into logs/dbt_build.log
    statuses = Counter()
    for node in result.result.results:
        status = str(node.status).split(".")[-1].lower()
        statuses[status] += 1
        logger.info("%-6s %-55s %.2fs", status.upper(), node.node.name, node.execution_time)
    logger.info("dbt build finished: %s", dict(statuses))
    return dict(statuses)


@task
def validate() -> dict:
    """Task 4: completeness checks, outliers, and descriptive statistics in Python.

    Raises ValidationError (failing the flow) if data was lost between stages.
    """
    logger = task_logger("validate")
    with duckdb.connect(str(DB_PATH), read_only=True) as con:
        return run_validation(con, RAW_DIR, WINDOW_START, logger)


@task
def score() -> list[dict]:
    """Task 5: composite health score and ranking, written back as health_ranking."""
    logger = task_logger("score")
    with duckdb.connect(str(DB_PATH)) as con:
        return run_scoring(con, logger).to_dict(orient="records")


@task
def plot() -> list[str]:
    """Task 6: save the three multi-dimensional plots to plots/ as PNG."""
    logger = task_logger("plot")
    with duckdb.connect(str(DB_PATH), read_only=True) as con:
        paths = make_plots(con, PLOTS_DIR)
    for path in paths:
        logger.info(
            "Saved %s", path.relative_to(PROJECT_DIR) if path.is_relative_to(PROJECT_DIR) else path
        )
    return [str(path) for path in paths]


# --- flow --------------------------------------------------------------------


@flow(name="dqb5ee-package-health-flow")
def package_health_flow() -> None:
    """Run the six pipeline tasks in order."""
    logger = task_logger("flow")
    logger.info("Repos: %s | window start: %s", ", ".join(REPOS), WINDOW_START.date())
    extract()
    load()
    dbt_build()
    validate()
    score()
    plot()
    logger.info("Flow complete")


if __name__ == "__main__":
    package_health_flow()

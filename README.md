# Open Source Package Health: GitHub Data Pipeline

DS3022 Data Project 2 · computing ID `dqb5ee` · **package set B**: `scikit-learn/scikit-learn`, `dask/dask`, `plotly/plotly.py`

One Prefect flow (`dqb5ee-package-health-flow` in `main.py`) pulls GitHub activity for the three repos from 2024-01-01 through the time of the run, and ranks them from healthiest to least healthy development community. The assignment text and rubric are in [ASSIGNMENT.md](ASSIGNMENT.md).

**Result (run of 2026-11-02):**

| Rank | Repo | Health score |
| --- | --- | --- |
| 1 | scikit-learn | 0.763 |
| 2 | plotly.py | 0.463 |
| 3 | dask | 0.360 |

```
GitHub API ─▶ 1 Extract ─▶ data/raw/*.json ─▶ 2 Load ─▶ packages.duckdb (raw_*) ─▶ 3 dbt build ─▶ marts
                                                                                     │
                                       plots/*.png ◀─ 6 Plot ◀─ 5 Score ◀─ 4 Validate ◀┘
```

## Setup and running

Requirements: Python 3.12, [pipenv](https://pipenv.pypa.io), and a GitHub personal access token. A classic token with no scopes is enough, because all three repos are public.

```bash
git clone https://github.com/dqb5ee/ds3022_dp2.git && cd ds3022_dp2
pipenv install --dev            # exact versions from Pipfile.lock
export GH_PAT=<your token>      # read from the environment; never stored in the repo
pipenv run python main.py       # runs all six tasks
```

If `GH_PAT` is not set, the flow falls back to the Prefect Secret block `dqb5ee-pat`, which the deployment uses. Logs go to whichever Prefect server your active profile points at. With no profile configured, Prefect starts a temporary local server.

**Expected runtime**

| Run | Time | API requests |
| --- | --- | --- |
| First (full) run | about 1 hour measured; 1–2 hours depending on how much of the token's hourly budget is free at the start | 7,244 |
| Later (incremental) runs | about 20 seconds (17 s measured) | 13 |

The full run takes more than the 5,000 requests per hour that GitHub allows, so it always includes at least one wait for the rate limit to reset. Tasks 2–6 take about 15 seconds together. You can interrupt a run at any time (Ctrl-C) and rerun the same command; it resumes without re-downloading anything.

**Other commands**

```bash
pipenv run pytest                                      # 37 offline tests (no API calls)
pipenv run ruff check . && pipenv run ruff format .    # lint and format
PIPELINE_REPOS=dask/dask PIPELINE_START=2026-10-01 pipenv run python main.py      # small dev run
PIPELINE_DATA_DIR=/tmp/dev pipenv run python main.py   # use a separate raw/ folder and database
PIPELINE_CONCURRENCY=off pipenv run python main.py     # fetch repos one at a time (default: auto)
PIPELINE_INGESTION=graphql pipenv run python main.py   # PRs and reviews via GraphQL (default: rest)
```

**Layout**

```
main.py                 the flow and its six tasks (plus helper fetch tasks)
deploy.py               registers the monthly Prefect deployment (see DEPLOYMENTS.md)
pipeline/               modules imported by the flow
  github.py             HTTP client: shared rate limiter, errors, pagination, landing files
  graphql.py            opt-in GraphQL ingestion of PRs and reviews, and its REST translation
  load.py · state.py    raw tables, upserts, _load_state watermarks
  validate.py           Task 4 checks, outliers, statistics
  scoring.py            Task 5 metrics, weights, ranking
  plots.py              Task 6 charts
models/staging/         dbt sources and stg_* models
models/marts/           fct_* and mart_* models, schema.yml docs and tests
macros/window.sql       window start, run time, bot rule
tests/                  pytest tests (test_*.py) and dbt singular tests (assert_*.sql)
plots/                  the three PNGs (committed)
dbt_project.yml · profiles.yml · Pipfile · Pipfile.lock · pyproject.toml
```

Not committed, by design: `data/`, `packages.duckdb`, `logs/`, `target/`, `.venv/`. Each task writes its own log file (`logs/extract.log`, `logs/load.log`, `logs/dbt_build.log`, `logs/validate.log`, `logs/score.log`, `logs/plot.log`), and dbt's own log goes to `logs/dbt/dbt.log`. Everything also goes to the Prefect logger.

## Task 1: Extract

For each repo, Task 1 fetches commits (`since` = window start), pull requests (`state=all`, sorted by `updated`, descending), reviews for every PR created in the window (merged or not), and all releases. It follows the `Link: rel="next"` header with `per_page=100`, and logs the record count for each endpoint and repo.

- **Pull requests have no date filter.** Pagination stops after the first page whose last PR was updated before the cutoff. A PR created in the window must also have been updated in it.
- **Primary rate limit.** `X-RateLimit-Remaining` and `X-RateLimit-Reset` are read on every response. When 20 or fewer requests remain, the task logs and sleeps until the reset time. In the full run: `Rate limit: 20 requests left, sleeping 5m 46s until 17:41:28`.
- **Other errors.**
  - On a 403 or 429 caused by the secondary rate limit, the code waits the `Retry-After` time, then raises `TransientHTTPError`.
  - 5xx responses, network errors and truncated JSON also raise `TransientHTTPError`.
  - The fetch tasks use Prefect `retries=3` with backoff (`retry_delay_seconds=[30, 120, 300]`, with jitter). A `retry_condition_fn` limits retries to transient errors.
  - Permanent errors such as a 404 fail immediately, with the URL and GitHub's message.
- **Landing files.** There is exactly one file per response page, at `data/raw/<owner>__<repo>/<endpoint>/page_NNNN.json`. Each holds `repo`, `endpoint`, `url`, `page`, `fetched_at`, `next_url`, and the unmodified `data`.
- **Resumability.**
  - If there is no `data/raw/_LOADED` marker, the run resumes: pages already on disk are reused, including their saved `next_url`, so a resumed run gets back to where it stopped without any requests.
  - Pages are written to a `.tmp` file and renamed, so a crash never leaves a half-written page. A page that fails to parse is deleted and fetched again.
  - If the `_LOADED` marker exists, everything on disk is already in DuckDB. The run then deletes `data/raw/` and fetches incrementally from the `_load_state` watermarks.
- **API odometer.** The client counts every request, and the total is logged for each run.
- **Concurrent fetching.** The three repos are fetched in parallel. `extract` maps the `extract_repo` task over the repos with Prefect's `.map`, so each repo runs in its own thread (`main.py`, `extract` and `extract_repo`). All threads share one `GitHubClient`, whose lock-guarded limiter (`_reserve` and `_record_budget` in `pipeline/github.py`) keeps the whole run under GitHub's limit:
  - Every request reserves a slot from the last known budget before it is sent.
  - When the budget reaches the 20-request buffer, all threads wait for the reset together, and the pause is logged once.

  `PIPELINE_CONCURRENCY=auto` (the default) runs in parallel on a real Prefect server. Without one, Prefect starts a temporary local server whose SQLite store logs `database is locked` errors under concurrent task runs, so `auto` fetches one repo at a time there and says so in the log. `on` and `off` force either mode. On the same 215-request window, parallel extraction took 50 s and sequential took 83 s.

**Interrupted run and its resumed run.** The full run was stopped with Ctrl-C partway through scikit-learn's reviews, then restarted:

```
Run 1 (flow run polar-crab)
17:00:11 | extract  | No data/raw yet: first run, fetching the full window
17:00:35 | fetch    | scikit-learn/scikit-learn commits: 3,340 records in 34 pages (34 fetched, 0 already on disk)
17:02:10 | fetch    | scikit-learn/scikit-learn pulls: 6,300 records in 63 pages (63 fetched, 0 already on disk)
17:02:11 | reviews  | scikit-learn/scikit-learn: fetching reviews for 5180 PRs created since 2024-01-01
17:09:34 | reviews  | scikit-learn/scikit-learn reviews: 1000/5180 PRs done
^C 17:11:59 | ERROR | Task run 'fetch_reviews-dbf' - Crash detected! Execution was aborted by an interrupt signal.
17:12:00 | flow     | Finished in state Crashed('Execution was aborted by an interrupt signal.')

Run 2 (flow run heavenly-moth)
17:12:26 | extract  | No _LOADED marker: resuming, pages already on disk will be skipped
17:12:26 | fetch    | scikit-learn/scikit-learn commits: 3,340 records in 34 pages (0 fetched, 34 already on disk)
17:12:26 | fetch    | scikit-learn/scikit-learn pulls: 6,300 records in 63 pages (0 fetched, 63 already on disk)
17:12:27 | reviews  | scikit-learn/scikit-learn reviews: 1000/5180 PRs done          <- 0.2 s, read from disk
17:35:46 | extract  | Rate limit: 20 requests left, sleeping 5m 46s until 17:41:28
17:43:41 | reviews  | scikit-learn/scikit-learn reviews: 18,216 records in 5185 pages (3844 fetched, 1341 already on disk)
17:57:20 | extract  | API odometer: 5,806 requests this run
```

The 1,438 requests made before the interruption were never repeated.

### GraphQL ingestion (opt-in: `PIPELINE_INGESTION=graphql`)

PRs and reviews can come from GitHub's GraphQL API instead of REST. Commits and releases stay on REST, and the default stays REST.

- **One query, 100 PRs with their reviews.** `PULLS_QUERY` in `pipeline/graphql.py` asks for 100 PRs, newest-updated first, each with up to 100 reviews, plus the `rateLimit` field. A PR with more than 100 reviews gets follow-up `REVIEWS_QUERY` pages.
- **Cursor pagination.** `fetch_graphql_pages` follows `pageInfo.endCursor` and stops once a page ends before the cutoff, as REST does.
  - Each response is landed unmodified, one file per page, in `pulls_graphql/` and `reviews_graphql/`.
  - Each file saves the next cursor, so resume works exactly as in REST.
- **Budget from the `rateLimit` field.** GraphQL has its own 5,000-point hourly budget, so it gets its own `GitHubClient`.
  - `post_graphql` reads `rateLimit.remaining` and `rateLimit.resetAt` from each response into the same lock-guarded limiter, and sums `rateLimit.cost` for the odometer.
  - A `RATE_LIMITED` error waits for the reset and retries. Other GraphQL errors fail with their message.
- **Translation at load time.** Task 2 turns GraphQL nodes into the REST record shape the staging models already read (`graphql_records`):
  - `mergedAt` becomes `merged_at`.
  - `MERGED` becomes `closed`.
  - Bot authors get REST's `[bot]` login suffix.
  - Each review gets its `pull_request_url`.

  So dbt, validation, scoring and plots are unchanged. Task 4's completeness check also covers the GraphQL files.

**REST vs. GraphQL, full window (2024-01-01 → 2026-11-02, all three repos):**

| | REST | GraphQL |
| --- | --- | --- |
| API requests | 7,244 | **181** (81 REST for commits and releases + 100 GraphQL, costing 100 points) |
| Extract time | about 57 min, including a rate-limit pause | **192 s** |
| Reviews of PRs created in the window | 21,871 | 21,871, with the same review ids |
| Health ranking | 0.763 / 0.463 / 0.361 | 0.762 / 0.463 / 0.361 |

How the two runs differ:
- **Extra reviews in GraphQL.** GraphQL also returns 9,019 reviews of PRs *created before* 2024 that were updated in the window. REST requested reviews only for in-window PRs. `fct_pull_requests` keeps only in-window PRs, so the metrics are the same.
- **Author names on 14 shared PRs.** Deleted accounts are `ghost` in REST and null in GraphQL, and a few accounts appear under different names (for example `Copilot` and `copilot-swe-agent[bot]`). State, merge times and first-review times match on every PR.
- **Two closed March PRs only in GraphQL:** scikit-learn #33523 and #33524, from one account. They were missing from REST's PR list during the October full run, although REST's single-PR endpoint returns them. That is most likely an account-level visibility change on GitHub's side.

## Task 2: Load

There is one table per endpoint (`raw_commits`, `raw_pull_requests`, `raw_pr_reviews`, `raw_releases`), with one row per record.

- **Columns:** `repo`, `id`, `updated_at`, `fetched_at`, `source_file` and `payload` (the full record as JSON). The primary key is `(repo, id)`. The natural keys are `sha` for commits, `number` for PRs, and `id` for reviews and releases.
- **Loading:** DuckDB's `read_json` reads every page file in one pass, and `unnest` splits each page into one row per record.
- **Upserts:** rows go in with `INSERT OR REPLACE` on `(repo, id)`. A record that landed twice in one run keeps only its most recently fetched copy.
- **One transaction:** all four tables and `_load_state` load inside a single transaction, and the `_LOADED` marker is written only after it commits. A failed load rolls back completely.
- **`_load_state`** has one row per repo and endpoint, with the newest `updated_at` loaded and the time the load finished. Task 1 uses those values as watermarks.

**Running Task 2 twice on the same files gives identical row counts:**

```
first load                                                     second load, same files
raw_commits:       7,531 records, rows      0 -> 7,531         rows  7,531 -> 7,531
raw_pull_requests: 8,500 records, rows      0 -> 8,500         rows  8,500 -> 8,500
raw_pr_reviews:   21,787 records, rows      0 -> 21,787        rows 21,787 -> 21,787
raw_releases:        204 records, rows      0 -> 204           rows    204 -> 204
```

**Request counts:** the full run took **7,244** requests (1,438 before the interruption plus 5,806 after; one landed page file = one request). An incremental run took **13**. An incremental run requests commits from 3 days before the commit watermark (see design decision 2), PRs updated since the PR watermark, and reviews only for new or updated PRs:

```
scikit-learn/scikit-learn: commits since 2026-10-25T13:07:43Z, PRs updated since 2026-10-28T21:40:21Z
scikit-learn/scikit-learn: fetching reviews for 1 PRs created since 2024-01-01 and updated since 2026-10-28T21:40:21Z
API odometer: 13 requests this run
```

## Task 3: dbt models and tests

`dbt build` runs inside the flow (through `PrefectDbtRunner`), and any model or test failure fails the flow. On the current data: **8 models, 27 tests, PASS=35**.

| Layer | Models |
| --- | --- |
| Staging (views) | `stg_commits`, `stg_pull_requests`, `stg_pr_reviews` (PENDING dropped), `stg_releases` (drafts dropped): typed UTC `timestamptz` columns, latest row per `(repo, id)` with `qualify row_number()`, bot flags |
| Facts (tables) | `fct_pull_requests` (PRs created on or after 2024-01-01, with flags and durations), `fct_releases` (gap to the previous release, computed *before* filtering to the window) |
| Marts (tables) | `mart_repo_monthly` (repo × month on a `generate_series` date spine, so empty months show 0), `mart_health_inputs` (one row per repo with the Task 5 metrics) |

- **Bot rule** (`macros/window.sql`): an account is a bot when `user.type = 'Bot' OR user.login LIKE '%[bot]'`. It applies to PR authors, reviewers and commit authors. A null user (a commit email not linked to an account, or a deleted account) is not a bot. On this data, the rule catches `dependabot[bot]`, `github-actions[bot]` and `Copilot` (GitHub's AI agent, registered as a Bot account).
- **First review** means the earliest review not by the PR's author and not by a bot.
- **Run time** is `max(fetched_at)` across the raw tables, so rebuilding without new data gives identical results. The dbt profile sets the session timezone to UTC, so months and the 180-day stale cutoff are computed in UTC.
- **Open PRs and medians.** PRs still open at run time (692 of them) are kept, flagged `is_open`, and given NULL `hours_to_merge` and `hours_to_close`, never a fake close date. `median()` ignores NULLs, so **median time to merge describes merged PRs only**, and it understates how long work really waits. The backlog metric `pct_open_stale` covers what that median leaves out. Likewise, never-reviewed PRs drop out of median time to first review, and they count as "not reviewed within 7 days".
- **Tests:**
  - generic tests: `unique` and `not_null` on every primary key, `relationships` from reviews to PRs, and `accepted_values` on both state columns
  - two singular tests: `assert_pr_closed_after_created` and `assert_review_after_pr_created`
  - every model and column is described in `schema.yml`, and the raw tables are declared as sources

## Task 4: Validation (Python, no dbt)

**Completeness checks.** Any data loss raises `ValidationError` and fails the flow.
1. Every distinct `(repo, id)` in the landed JSON files is in its raw table. This is checked for all 12 repo/endpoint pairs, reading the files with Python's `json` module rather than DuckDB.
2. Raw rows minus the rows staging drops by design (PENDING reviews, draft releases) equal the staging rows. Both dropped counts are 0, so the counts match exactly: 7,547 / 8,557 / 21,871 / 204. GitHub's API returns draft releases only to users with push access, and pending reviews are unsubmitted drafts that GitHub shows only to their author on the website; none appear among the 21,871 reviews.
3. Every repo has commits in every complete month. 34 complete months are checked per repo, and one fails: dask had no commits in October 2026. It is logged as a warning rather than failing the flow (`WARNING: dask/dask has no commits in 2026-10. Not failing the flow: ...`); see design decision 6.

**Outliers.** All flagged records are **kept**: none are capped or dropped.

- **Time to merge.** The cutoff is **merged more than 365 days after opening**. A statistical fence fails on data this skewed: Q3 + 1.5 × IQR on log hours lands at 3–76 years, and on raw hours it flags hundreds of ordinary PRs. This cutoff flags **29 PRs**: 24 from scikit-learn, 5 from plotly.py, none from dask.

  <details><summary>The 29 flagged PRs</summary>

  | Repo | PR | Created | Merged | Days |
  | --- | --- | --- | --- | --- |
  | scikit-learn | 28464 | 2024-02-19 | 2026-04-06 | 777 |
  | scikit-learn | 29026 | 2024-05-15 | 2026-04-09 | 694 |
  | scikit-learn | 28760 | 2024-04-03 | 2026-02-19 | 687 |
  | scikit-learn | 29532 | 2024-07-21 | 2026-04-09 | 627 |
  | scikit-learn | 29499 | 2024-07-16 | 2026-04-03 | 626 |
  | scikit-learn | 29641 | 2024-08-08 | 2026-03-03 | 571 |
  | scikit-learn | 28043 | 2024-01-02 | 2025-06-26 | 541 |
  | scikit-learn | 29661 | 2024-08-12 | 2026-01-06 | 512 |
  | scikit-learn | 30869 | 2025-02-20 | 2026-07-06 | 501 |
  | scikit-learn | 29155 | 2024-06-01 | 2025-10-06 | 492 |
  | plotly.py | 5232 | 2025-06-17 | 2026-10-21 | 492 |
  | scikit-learn | 31413 | 2025-05-22 | 2026-09-22 | 488 |
  | scikit-learn | 30859 | 2025-02-19 | 2026-05-19 | 454 |
  | scikit-learn | 28971 | 2024-05-07 | 2025-07-31 | 450 |
  | scikit-learn | 29097 | 2024-05-24 | 2025-08-12 | 445 |
  | scikit-learn | 28755 | 2024-04-02 | 2025-06-18 | 442 |
  | scikit-learn | 29307 | 2024-06-19 | 2025-09-02 | 440 |
  | scikit-learn | 30508 | 2024-12-18 | 2026-02-23 | 432 |
  | plotly.py | 5311 | 2025-08-08 | 2026-10-08 | 427 |
  | plotly.py | 5262 | 2025-07-03 | 2026-09-02 | 426 |
  | plotly.py | 5310 | 2025-08-07 | 2026-10-07 | 426 |
  | scikit-learn | 29022 | 2024-05-14 | 2025-07-01 | 413 |
  | plotly.py | 5285 | 2025-07-18 | 2026-08-31 | 409 |
  | scikit-learn | 32042 | 2025-08-28 | 2026-10-09 | 407 |
  | scikit-learn | 31127 | 2025-04-01 | 2026-05-07 | 400 |
  | scikit-learn | 29310 | 2024-06-20 | 2025-07-25 | 400 |
  | scikit-learn | 28559 | 2024-03-01 | 2025-03-27 | 391 |
  | scikit-learn | 30134 | 2024-10-22 | 2025-11-05 | 379 |
  | scikit-learn | 30751 | 2025-02-02 | 2026-02-06 | 369 |

  </details>

- **Weekly commits.** The cutoff is **more than Q3 + 3 × IQR** of a repo's weekly commits (Tukey's "far out" fence). Weeks with zero commits count, so the quartiles reflect quiet weeks. This flags **6 weeks**:

  | Repo | Week of | Commits | Bot commits | Authors | Cutoff |
  | --- | --- | --- | --- | --- | --- |
  | dask | 2024-01-08 | 80 | 0 | 7 | 42 |
  | dask | 2024-01-15 | 72 | 0 | 6 | 42 |
  | dask | 2024-01-29 | 45 | 0 | 8 | 42 |
  | dask | 2024-03-04 | 43 | 1 | 9 | 42 |
  | plotly.py | 2024-10-21 | 98 | 0 | 6 | 84 |
  | scikit-learn | 2025-10-06 | 83 | 0 | 44 | 56 |

**Why I kept them.** My first instinct with outliers was to clean them out, but the more I looked at these records, the less they looked like errors. Anything truly impossible (a PR closed before it was opened, a review before its PR existed) is already rejected by the dbt singular tests, and the burst weeks are human commits -- 0–1 bot commits each, and one week had 44 authors, which honestly looks more like a sprint than a glitch. Slow merges also seemed to me like evidence about health in their own right, so dropping them would mostly just flatter the repos that have them. Further, they barely move the scores. Scoring uses medians and shares, and without the outliers, median merge time moves by at most about 2 hours. `commits_per_week` is a mean, so it moves the most (dask 9.26 → 7.63), but dask is last on that metric either way. Capping wasn't a good fit either, since it would distort the 90th percentiles reported below.

**Descriptive statistics**, read from the marts and never recomputed. These are medians and 90th percentiles, because the durations are right-skewed. Times are in hours:

| Repo | PRs | Review median | Review p90 | Merge median | Merge p90 | Commits/week | Releases/year |
| --- | --- | --- | --- | --- | --- | --- | --- |
| dask | 1,226 | 12.3 | 211.5 | 12.3 | 216.8 | 9.26 | 15.50 |
| plotly.py | 686 | 16.1 | 693.2 | 40.6 | 1,130.2 | 19.02 | 10.21 |
| scikit-learn | 5,217 | 13.1 | 274.4 | 36.1 | 838.8 | 22.62 | 5.28 |

## Task 5: Health score and ranking

**Metrics.** There are ten metrics across six dimensions, all read from `mart_health_inputs`. Every one is a rate, share, median or size-normalized slope, so a big project cannot win by volume alone. Raw volume (`commits_per_week`, `active_contributors_per_quarter`) is left out: scikit-learn has about 6 times dask's contributors, which reflects size, not health.

| Dimension (weight) | Metric | Definition | Healthier if |
| --- | --- | --- | --- |
| Responsiveness (28.6%) | `median_hours_to_first_review` | Median hours from PR creation to the first review not by the author or a bot | lower |
| | `pct_reviewed_within_7d` | Share of PRs (opened 7+ days before run time) reviewed within 7 days | higher |
| | `pct_merged_with_approval` | Share of merged PRs with an approving non-author, non-bot review | higher |
| Contributor base (23.8%) | `top_author_share` | Share of merged PRs written by the most prolific non-bot author | lower |
| Activity (19.0%) | `commit_trend_pct` | **Trend:** regression slope of monthly commits over complete months ÷ average monthly commits | higher |
| Release cadence (14.3%) | `releases_per_year` | Published releases per year of the window | higher |
| | `release_gap_cv` | Regularity: coefficient of variation of days between releases | lower |
| Backlog (9.5%) | `pct_open_stale` | Share of open PRs with no activity in 180+ days | lower |
| Throughput (4.8%) | `merge_rate` | Merged ÷ (merged + closed unmerged) | higher |
| | `median_hours_to_merge` | Median hours from PR creation to merge | lower |

**Trend component.** `commit_trend_pct` captures direction of change, not just level. It is the regression slope over all complete months, divided by the repo's average month so that repos of different sizes are comparable. Dask is losing about 7.5% of an average month's commits every month. The other two repos are close to flat (about −1%).

**Scoring.**
1. **Scale each metric across the three repos with min-max.** Metrics where lower is healthier are flipped first, so best = 1 and worst = 0.
2. **Average** a dimension's metrics to get its subscore.
3. **Weight** the subscores and add them to get the health score.

**Why min-max.** I chose min-max because it keeps the proportional spacing between repos: the middle repo lands wherever it actually falls between best and worst, where ranks would put a full step between two repos that are basically tied. It also gives a 0–1 scale that is easy to read. The trade-off I had to sit with is that it stretches every metric to the full 0–1 range, even when the repos barely differ -- `pct_reviewed_within_7d`, for example, only spans 55–64%. That worried me at first, but I think it's acceptable here for three reasons. The stretched gaps are real rather than noise: scikit-learn's 64.0% ± 1.3 points is clearly above dask's 55.4% ± 2.8 and plotly.py's 54.6% ± 3.8. Statistical ties also stay close (dask and plotly.py score 0.09 and 0.00 on that metric). And the ranking doesn't depend on it, since the sensitivity check below shows first place holds under z-score and rank scaling too. Each run logs every metric's spread, so the effect stays visible.

**Why these weights.** They are **rank-sum weights**: dimension *k* of *n* = 6 gets (*n* − *k* + 1) ÷ 21. I took the order from [ASSESSING-HEALTH.md](ASSESSING-HEALTH.md), because its list reads as ordered by importance (it "ranks last" raw volume metrics):
1. maintainer responsiveness
2. bus factor / contributor diversity
3. recency of activity
4. release practices
5. PR backlog
6. PR acceptance

My first draft of the weights was hand-picked, and when I checked it against the document, it didn't actually follow the document's order. That's what pushed me toward a formula. Hand-picked numbers invite a "why 15% and not 17%?" question I couldn't really answer, and equal weights would ignore the document's priorities altogether. Rank-sum takes the weights from a cited ordering with a standard formula, and the one assumption I'm making is that the steps between ranks are equal. The low throughput weight also made sense to me on its own terms, since merge rate and merge time seem to confuse rigor with health -- scikit-learn merges slowest and rejects the most, yet 98.8% of its merged PRs have an approving review.

**Ranking** (also written to DuckDB as `health_ranking`, with per-metric scores in `health_metric_scores`):

| Rank | Repo | Score | Responsiveness | Contributor base | Activity | Release cadence | Backlog | Throughput |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | scikit-learn | 0.763 | 0.934 | 1.000 | 0.959 | 0.500 | 0.000 | 0.080 |
| 2 | plotly.py | 0.463 | 0.231 | 0.000 | 1.000 | 0.692 | 1.000 | 0.263 |
| 3 | dask | 0.360 | 0.362 | 0.313 | 0.000 | 0.500 | 0.667 | 1.000 |

**Sensitivity check** (logged on every run):
- **scikit-learn is first in all 10 scenarios:** min-max, z-score or rank scaling; rank-sum or equal weights; and with each dimension removed in turn. That includes removing contributor base, so it is not winning on size.
- **plotly.py and dask swap** only under rank scaling or with activity removed. Their order rests on dask's declining commit trend.

## Task 6: Plots

All three plots use one fixed color per repo: scikit-learn blue, plotly.py aqua, dask orange. The palette was checked for color-vision deficiency. Every plot also has a legend and direct labels, so identity never depends on color alone.

![Dimension profile](plots/1_dimension_profile.png)

**Dimension profile.** The three panels are in rank order, each titled with its rank and score, and show the six dimension subscores with their weights. What stood out to me first is that no repo is best at everything, so the ranking really comes down to *which* dimensions each repo wins. scikit-learn is best or near-best on the three heaviest dimensions (responsiveness, contributor base and activity trend, which together are 71% of the weight), but it is worst on backlog and throughput. dask is nearly the mirror image: it merges fastest and most often, but scores worst on activity trend and low on contributor base. plotly.py sits somewhere in between, best on backlog but worst on contributor base, where a single author wrote 34% of its merged PRs. Seeing them side by side, I read it as a trade-off between rigor and speed -- scikit-learn's slow, selective merging comes with near-universal approving reviews, while dask's fast merging comes from a small, shrinking core.

![Monthly trends](plots/2_monthly_trends.png)

**Monthly trends.** There is one panel per metric from `mart_repo_monthly`, with a line per repo from January 2024 to November 2026 (November is partial, so it's drawn as a hollow marker). The story that jumped out at me was dask's decline. Its commits fell from over 200 a month in early 2024 to none at all in October 2026, and its monthly merge ratio collapsed to 17%, 14% and then 0% from August to October. What made me look twice is that October also brought its most new PRs since early 2024 (64, from 43 authors), and none were merged, which suggests outside contributions are arriving faster than anyone merges them. That is the activity trend driving its last place. scikit-learn tells a different story: PRs closed without merging grew from about 20 a month in early 2024 to 67–92 a month in August–October 2026, while its merge ratio drifted from about 85% to under 50%. At first that read to me like a slowdown, but active contributors and PRs opened stayed high or grew, so I interpret it more as a growing volume of contributions that it declines. The review-time panels (log scale) are steady for scikit-learn and spiky for the two smaller repos, since their monthly medians rest on few PRs -- which is why the score uses whole-window medians instead.

![Review speed vs. merge ratio](plots/3_review_vs_merge.png)

**Review speed vs. merge ratio.** Each bubble is one repo-month, with median hours to first review on the x-axis (log scale), merge ratio on the y-axis, bubble size for active contributors and color for the repo; the diamonds mark each repo's whole-window values. I expected faster reviews to line up with more merges, but there isn't a simple relationship like that. The overall diamonds sit within a few hours of each other on review speed, yet range from 69% to 87% on merge ratio. What separates the repos seems to be consistency more than speed. scikit-learn's large bubbles cluster tightly between about 5 and 30 hours, while dask's and plotly.py's small bubbles spread from under an hour to hundreds of hours. Some months they respond almost instantly and other months not at all, which to me is what a project looks like when it relies on two or three people.

## Design decisions

These are the places where the implementation deliberately reads the rubric's wording differently, and why:

1. **Review landing files are `reviews/pr_<number>_page_NNNN.json`.** Reviews are fetched one PR at a time, so the plain `page_NNNN.json` pattern would collide. Each file also stores a `next_url` field (from the `Link` header), so a resumed run can follow its saved pages without any API calls. The `data` body is unmodified.
2. **`updated_at` for commits, reviews and releases** uses the commit date, `submitted_at` and `published_at`. Only PRs carry a real `updated_at`, and Task 1 needs a commit timestamp from `_load_state` to set `since`. Commits are re-read from 3 days before their watermark, because a commit is dated when it was written, not when it reached the default branch. PRs need no overlap.
3. **Staging columns are renamed** (`pr_number`, `author_login`, …) and given combined keys (`pr_key = repo#number`, `commit_key`), because PR numbers repeat across repos and dbt's `unique` and `relationships` tests take one column.
4. **`mart_health_inputs` has three unscored columns:**
   - `commits_per_week`, used by Task 4, and `commit_trend`, the raw slope; both are the rubric's own examples
   - `active_contributors_per_quarter`, a per-quarter rate

   None is a raw count.
5. **The raw-to-staging check subtracts by-design drops.** The rubric requires staging to drop PENDING reviews and drafts, so it is raw rows minus those rows that must equal staging. Both counts are 0 for this token, so the totals match exactly.
6. **An empty complete month warns instead of failing.** Task 1 always pages to the last page, so a complete month with no commits means the repo was inactive, not that data was lost. This happened: October 2026 ended with no dask commits. The 2026-11-02 run logs it as a warning and completes, where the strict rule would have failed the whole flow at Task 4 on real, correctly fetched data. The data-loss checks (1 and 2 above) still fail the flow.
7. **Contributor base is scored with `top_author_share`, not bus factor.** The rubric's bus factor (the fewest authors making up 50% of merged PRs) is a raw count, which `mart_health_inputs` must not hold. Dividing it by contributor count inverts its meaning: scikit-learn's 568 mostly one-time authors would make it look the most fragile. The top author's share measures the same dependence on a few people and orders the repos the same way. Bus factor (scikit-learn 8, dask 3, plotly.py 2) is still logged as context.

**Known noise:** after a run that includes dbt, Python may print `nanobind: leaked ...` lines as it exits. They come from DuckDB objects that dbt-duckdb keeps cached until the program ends. The flow has already finished `Completed` by then, the exit code is 0, and no results are affected.

## Extended items

| Item | Status |
| --- | --- |
| API odometer | Done: each flow run logs its total, e.g. `API odometer: 5,806 requests this run` for the resumed full run and `13` for an incremental run. The interrupted first run ended before its odometer line; counting its landed pages (one per request) gives 1,438, so 7,244 in total. |
| GraphQL ingestion | Done (opt-in, `PIPELINE_INGESTION=graphql`): PRs and reviews via GraphQL with cursor pagination and the `rateLimit` budget; full window in 181 requests and 192 s vs. REST's 7,244 requests and about 57 min, with identical in-window reviews. See **GraphQL ingestion** under Task 1. |
| Concurrent fetching | Done: repos are fetched in parallel with Prefect `.map` under a shared, lock-guarded rate limiter; see **Concurrent fetching** in Task 1 for where it lives in the code. Parallel 50 s vs. sequential 83 s on the same 215 requests. |
| Scheduled deployment | Done: `dqb5ee-deployment` on `uvasds-k8s-pool`, monthly at midnight Eastern on the 28th, registered by `deploy.py`. The manually triggered run `modest-mayfly` fetched the full window in parallel (7,305 requests) and finished `Completed` in 34 min. See [DEPLOYMENTS.md](DEPLOYMENTS.md) for the command and the log. |

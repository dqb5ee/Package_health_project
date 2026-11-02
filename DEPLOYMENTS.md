# dqb5ee deployment (extended item)

A monthly Prefect deployment of the package health flow on the course work pool. It is registered by [`deploy.py`](deploy.py).

**Deployment command** (run from the project root after creating the Secret block `dqb5ee-pat`):

```bash
pipenv run python deploy.py
```

| Setting | Value |
| --- | --- |
| Deployment | `dqb5ee-package-health-flow/dqb5ee-deployment` |
| Source | `https://github.com/dqb5ee/ds3022_dp2.git`, branch `main`, cloned at run time with `GitRepository(credentials={"access_token": Secret.load("dqb5ee-pat")})` |
| Entrypoint | `main.py:package_health_flow` |
| Work pool | `uvasds-k8s-pool`, with the required `job_variables` (2 CPU, 2Gi requested, 4Gi limit) |
| Schedule | `Cron("0 0 28 * *", timezone="America/New_York")`: midnight Eastern on the 28th of every month |
| Token | The flow reads the Secret block when no `GH_PAT` is set, as on the worker. The deployment stores only the reference `{{ prefect.blocks.secret.dqb5ee-pat }}`, never the token. |

**Notes**
- **A first attempt failed at startup.** Run `ludicrous-stingray` set `EXTRA_PIP_PACKAGES` to the Pipfile's pins. The pool's image (`ghcr.io/uvads/prefect-k8s-worker:3.9.0-python3.12`) already had 148 of the 149 packages and has a read-only file system, so the install failed replacing dbt before the flow began. `deploy.py` now installs nothing.
- **Each remote run is a full run.** The worker starts from an empty checkout, with no saved `data/raw/` or `packages.duckdb`, so a remote run fetches the full window. Incremental runs apply locally, where the database persists. With parallel fetching, the full run took 34 minutes (7,305 requests).

## Manually triggered run: `modest-mayfly` (2026-11-02, from the Prefect UI "Run" button)

The run started at 22:30:51 UTC and finished `Completed` at 23:05:06 UTC (34 min 15 s). Times below are UTC.

Key lines:

```
22:30:41 | INFO    | Worker 'KubernetesWorker 9b5579bd-3a84-4b0b-a05a-28e2a22d6e11' submitting flow run 'a7b029fb-52c0-475a-852f-907bf550af8f'
22:30:41 | INFO    | Kubernetes job 'modest-mayfly-n6dbh' created in namespace 'uvasds-services'
22:30:46 | INFO    | Deployment step 'git_clone' completed successfully
22:30:51 | INFO    | Beginning flow run 'modest-mayfly' for flow 'dqb5ee-package-health-flow'
22:30:51 | INFO    | Repos: scikit-learn/scikit-learn, dask/dask, plotly/plotly.py | window start: 2024-01-01
22:30:51 | INFO    | No data/raw yet: first run, fetching the full window
22:30:51 | INFO    | Fetching 3 repos in parallel (PIPELINE_CONCURRENCY=auto)
22:30:59 | INFO    | dask/dask commits: 1,371 records in 14 pages (14 fetched, 0 already on disk)
22:31:06 | INFO    | plotly/plotly.py commits: 2,827 records in 29 pages (29 fetched, 0 already on disk)
22:31:15 | INFO    | dask/dask pulls: 1,500 records in 15 pages (15 fetched, 0 already on disk)
22:31:15 | INFO    | scikit-learn/scikit-learn commits: 3,351 records in 34 pages (34 fetched, 0 already on disk)
22:31:19 | INFO    | plotly/plotly.py pulls: 900 records in 9 pages (9 fetched, 0 already on disk)
22:32:43 | INFO    | scikit-learn/scikit-learn pulls: 6,400 records in 64 pages (64 fetched, 0 already on disk)
22:34:51 | INFO    | plotly/plotly.py reviews: 1,592 records in 686 pages (686 fetched, 0 already on disk)
22:34:52 | INFO    | plotly/plotly.py releases: 109 records in 2 pages (2 fetched, 0 already on disk)
22:37:39 | INFO    | dask/dask reviews: 1,985 records in 1226 pages (1226 fetched, 0 already on disk)
22:37:40 | INFO    | dask/dask releases: 44 records in 1 pages (1 fetched, 0 already on disk)
22:45:33 | INFO    | Rate limit: 20 requests left, sleeping 0m 30s until 22:45:59
23:04:31 | INFO    | scikit-learn/scikit-learn reviews: 18,294 records in 5224 pages (5224 fetched, 0 already on disk)
23:04:31 | INFO    | scikit-learn/scikit-learn releases: 51 records in 1 pages (1 fetched, 0 already on disk)
23:04:31 | INFO    | API odometer: 7,305 requests this run
23:04:43 | INFO    | raw_commits: 7,549 records in files, rows 0 before -> 7,549 after
23:04:43 | INFO    | raw_pull_requests: 8,800 records in files, rows 0 before -> 8,800 after
23:04:43 | INFO    | raw_pr_reviews: 21,871 records in files, rows 0 before -> 21,871 after
23:04:43 | INFO    | raw_releases: 204 records in files, rows 0 before -> 204 after
23:04:43 | INFO    | Created _LOADED: the next run starts fresh from the _load_state watermarks
23:05:00 | INFO    | Done. PASS=35 WARN=0 ERROR=0 SKIP=0 NO-OP=0 REUSED=0 TOTAL=35
23:05:02 | INFO    | Data-loss checks passed: files -> raw tables -> staging models reconcile
23:05:02 | INFO    | Complete months checked per repo: 34; months with no commits: 1
23:05:02 | WARNING | WARNING: dask/dask has no commits in 2026-10. Not failing the flow: an empty complete month means the repo was inactive (GitHub returned no commits), not that data was lost.
23:05:06 | INFO    | Saved plots/1_dimension_profile.png
23:05:06 | INFO    | Saved plots/2_monthly_trends.png
23:05:06 | INFO    | Saved plots/3_review_vs_merge.png
23:05:06 | INFO    | Flow complete
```

<details><summary>Full run log (259 log entries)</summary>

```
22:30:41 | INFO    | Worker 'KubernetesWorker 9b5579bd-3a84-4b0b-a05a-28e2a22d6e11' submitting flow run 'a7b029fb-52c0-475a-852f-907bf550af8f'
22:30:41 | INFO    | Creating Kubernetes job...
22:30:41 | INFO    | Kubernetes job 'modest-mayfly-n6dbh' created in namespace 'uvasds-services'
22:30:41 | INFO    | Flow run 'modest-mayfly' submitted to infrastructure
22:30:45 | INFO    | Running 1 deployment pull step(s)
22:30:45 | INFO    | Executing deployment step: git_clone
22:30:46 | INFO    | Deployment step 'git_clone' completed successfully
22:30:46 | INFO    | All deployment steps completed successfully
22:30:51 | INFO    | Beginning flow run 'modest-mayfly' for flow 'dqb5ee-package-health-flow'
22:30:51 | INFO    | Repos: scikit-learn/scikit-learn, dask/dask, plotly/plotly.py | window start: 2024-01-01
22:30:51 | INFO    | No data/raw yet: first run, fetching the full window
22:30:51 | INFO    | Fetching 3 repos in parallel (PIPELINE_CONCURRENCY=auto)
22:30:51 | INFO    | scikit-learn/scikit-learn: commits since 2024-01-01T00:00:00Z, PRs updated since 2024-01-01T00:00:00Z
22:30:51 | INFO    | dask/dask: commits since 2024-01-01T00:00:00Z, PRs updated since 2024-01-01T00:00:00Z
22:30:51 | INFO    | plotly/plotly.py: commits since 2024-01-01T00:00:00Z, PRs updated since 2024-01-01T00:00:00Z
22:30:59 | INFO    | dask/dask commits: 1,371 records in 14 pages (14 fetched, 0 already on disk)
22:30:59 | INFO    | Finished in state Completed()
22:31:06 | INFO    | plotly/plotly.py commits: 2,827 records in 29 pages (29 fetched, 0 already on disk)
22:31:06 | INFO    | Finished in state Completed()
22:31:15 | INFO    | dask/dask pulls: 1,500 records in 15 pages (15 fetched, 0 already on disk)
22:31:15 | INFO    | Finished in state Completed()
22:31:15 | INFO    | dask/dask: fetching reviews for 1226 PRs created since 2024-01-01 and updated since 2024-01-01T00:00:00Z
22:31:15 | INFO    | scikit-learn/scikit-learn commits: 3,351 records in 34 pages (34 fetched, 0 already on disk)
22:31:15 | INFO    | Finished in state Completed()
22:31:19 | INFO    | plotly/plotly.py pulls: 900 records in 9 pages (9 fetched, 0 already on disk)
22:31:19 | INFO    | Finished in state Completed()
22:31:19 | INFO    | plotly/plotly.py: fetching reviews for 685 PRs created since 2024-01-01 and updated since 2024-01-01T00:00:00Z
22:32:43 | INFO    | scikit-learn/scikit-learn pulls: 6,400 records in 64 pages (64 fetched, 0 already on disk)
22:32:43 | INFO    | Finished in state Completed()
22:32:44 | INFO    | scikit-learn/scikit-learn: fetching reviews for 5219 PRs created since 2024-01-01 and updated since 2024-01-01T00:00:00Z
22:33:59 | INFO    | plotly/plotly.py reviews: 500/685 PRs done
22:34:05 | INFO    | dask/dask reviews: 500/1226 PRs done
22:34:51 | INFO    | plotly/plotly.py reviews: 1,592 records in 686 pages (686 fetched, 0 already on disk)
22:34:51 | INFO    | Finished in state Completed()
22:34:52 | INFO    | plotly/plotly.py releases: 109 records in 2 pages (2 fetched, 0 already on disk)
22:34:52 | INFO    | Finished in state Completed()
22:34:52 | INFO    | Finished in state Completed()
22:35:50 | INFO    | scikit-learn/scikit-learn reviews: 500/5219 PRs done
22:36:46 | INFO    | dask/dask reviews: 1000/1226 PRs done
22:37:39 | INFO    | dask/dask reviews: 1,985 records in 1226 pages (1226 fetched, 0 already on disk)
22:37:39 | INFO    | Finished in state Completed()
22:37:40 | INFO    | dask/dask releases: 44 records in 1 pages (1 fetched, 0 already on disk)
22:37:40 | INFO    | Finished in state Completed()
22:37:40 | INFO    | Finished in state Completed()
22:39:01 | INFO    | scikit-learn/scikit-learn reviews: 1000/5219 PRs done
22:42:05 | INFO    | scikit-learn/scikit-learn reviews: 1500/5219 PRs done
22:45:04 | INFO    | scikit-learn/scikit-learn reviews: 2000/5219 PRs done
22:45:33 | INFO    | Rate limit: 20 requests left, sleeping 0m 30s until 22:45:59
22:48:36 | INFO    | scikit-learn/scikit-learn reviews: 2500/5219 PRs done
22:51:34 | INFO    | scikit-learn/scikit-learn reviews: 3000/5219 PRs done
22:54:30 | INFO    | scikit-learn/scikit-learn reviews: 3500/5219 PRs done
22:57:11 | INFO    | scikit-learn/scikit-learn reviews: 4000/5219 PRs done
23:00:01 | INFO    | scikit-learn/scikit-learn reviews: 4500/5219 PRs done
23:03:13 | INFO    | scikit-learn/scikit-learn reviews: 5000/5219 PRs done
23:04:31 | INFO    | scikit-learn/scikit-learn reviews: 18,294 records in 5224 pages (5224 fetched, 0 already on disk)
23:04:31 | INFO    | Finished in state Completed()
23:04:31 | INFO    | scikit-learn/scikit-learn releases: 51 records in 1 pages (1 fetched, 0 already on disk)
23:04:31 | INFO    | Finished in state Completed()
23:04:31 | INFO    | Finished in state Completed()
23:04:31 | INFO    | API odometer: 7,305 requests this run
23:04:31 | INFO    | Finished in state Completed()
23:04:31 | INFO    | Loading /tmp/prefect-flow-run-mmqdue79/ds3022_dp2-main/data/raw into packages.duckdb
23:04:43 | INFO    | raw_commits: 7,549 records in files, rows 0 before -> 7,549 after
23:04:43 | INFO    | raw_pull_requests: 8,800 records in files, rows 0 before -> 8,800 after
23:04:43 | INFO    | raw_pr_reviews: 21,871 records in files, rows 0 before -> 21,871 after
23:04:43 | INFO    | raw_releases: 204 records in files, rows 0 before -> 204 after
23:04:43 | INFO    | Created _LOADED: the next run starts fresh from the _load_state watermarks
23:04:43 | INFO    | Finished in state Completed()
23:04:43 | INFO    | Running dbt build --vars {"window_start": "2024-01-01"} --log-path /tmp/prefect-flow-run-mmqdue79/ds3022_dp2-main/logs/dbt
23:04:44 | INFO    | Running with dbt=1.12.6
23:04:44 | INFO    | Registered adapter: duckdb=1.11.0
23:04:44 | INFO    | Unable to do partial parsing because saved manifest not found. Starting full parse.
23:04:48 | INFO    | Found 8 models, 27 data tests, 4 sources, 503 macros
23:04:49 | INFO    | Concurrency: 4 threads (target='dev')
23:04:49 | INFO    | 1 of 35 START sql view model main.stg_commits .................................. [RUN]
23:04:49 | INFO    | 2 of 35 START sql view model main.stg_pr_reviews ............................... [RUN]
23:04:49 | INFO    | 3 of 35 START sql view model main.stg_pull_requests ............................ [RUN]
23:04:49 | INFO    | 4 of 35 START sql view model main.stg_releases ................................. [RUN]
23:04:49 | INFO    | 2 of 35 OK created sql view model main.stg_pr_reviews .......................... [OK in 0.23s]
23:04:49 | INFO    | 1 of 35 OK created sql view model main.stg_commits ............................. [OK in 0.25s]
23:04:49 | INFO    | 3 of 35 OK created sql view model main.stg_pull_requests ....................... [OK in 0.26s]
23:04:49 | INFO    | 5 of 35 START test accepted_values_stg_pr_reviews_state__APPROVED__CHANGES_REQUESTED__COMMENTED__DISMISSED  [RUN]
23:04:49 | INFO    | 6 of 35 START test not_null_stg_pr_reviews_pr_key .............................. [RUN]
23:04:49 | INFO    | 4 of 35 OK created sql view model main.stg_releases ............................ [OK in 0.24s]
23:04:49 | INFO    | 7 of 35 START test not_null_stg_pr_reviews_review_id ........................... [RUN]
23:04:49 | INFO    | 8 of 35 START test not_null_stg_pr_reviews_state ............................... [RUN]
23:04:49 | INFO    | 7 of 35 PASS not_null_stg_pr_reviews_review_id ................................. [PASS in 0.07s]
23:04:49 | INFO    | 9 of 35 START test not_null_stg_pr_reviews_submitted_at ........................ [RUN]
23:04:49 | INFO    | 6 of 35 PASS not_null_stg_pr_reviews_pr_key .................................... [PASS in 0.38s]
23:04:49 | INFO    | 10 of 35 START test unique_stg_pr_reviews_review_id ............................ [RUN]
23:04:49 | INFO    | 8 of 35 PASS not_null_stg_pr_reviews_state ..................................... [PASS in 0.43s]
23:04:49 | INFO    | 11 of 35 START test not_null_stg_commits_commit_key ............................ [RUN]
23:04:49 | INFO    | 9 of 35 PASS not_null_stg_pr_reviews_submitted_at .............................. [PASS in 0.38s]
23:04:49 | INFO    | 12 of 35 START test unique_stg_commits_commit_key .............................. [RUN]
23:04:49 | INFO    | 5 of 35 PASS accepted_values_stg_pr_reviews_state__APPROVED__CHANGES_REQUESTED__COMMENTED__DISMISSED  [PASS in 0.58s]
23:04:49 | INFO    | 13 of 35 START test accepted_values_stg_pull_requests_state__open__closed ...... [RUN]
23:04:49 | INFO    | 10 of 35 PASS unique_stg_pr_reviews_review_id .................................. [PASS in 0.36s]
23:04:49 | INFO    | 14 of 35 START test assert_pr_closed_after_created ............................. [RUN]
23:04:49 | INFO    | 11 of 35 PASS not_null_stg_commits_commit_key .................................. [PASS in 0.30s]
23:04:49 | INFO    | 12 of 35 PASS unique_stg_commits_commit_key .................................... [PASS in 0.29s]
23:04:49 | INFO    | 15 of 35 START test assert_review_after_pr_created ............................. [RUN]
23:04:49 | INFO    | 16 of 35 START test not_null_stg_pull_requests_created_at ...................... [RUN]
23:04:50 | INFO    | 13 of 35 PASS accepted_values_stg_pull_requests_state__open__closed ............ [PASS in 1.17s]
23:04:50 | INFO    | 17 of 35 START test not_null_stg_pull_requests_pr_key .......................... [RUN]
23:04:51 | INFO    | 16 of 35 PASS not_null_stg_pull_requests_created_at ............................ [PASS in 1.92s]
23:04:51 | INFO    | 17 of 35 PASS not_null_stg_pull_requests_pr_key ................................ [PASS in 0.99s]
23:04:51 | INFO    | 18 of 35 START test not_null_stg_pull_requests_state ........................... [RUN]
23:04:51 | INFO    | 19 of 35 START test relationships_stg_pr_reviews_pr_key__pr_key__ref_stg_pull_requests_  [RUN]
23:04:51 | INFO    | 15 of 35 PASS assert_review_after_pr_created ................................... [PASS in 2.04s]
23:04:51 | INFO    | 20 of 35 START test unique_stg_pull_requests_pr_key ............................ [RUN]
23:04:51 | INFO    | 14 of 35 PASS assert_pr_closed_after_created ................................... [PASS in 2.12s]
23:04:51 | INFO    | 21 of 35 START test not_null_stg_releases_published_at ......................... [RUN]
23:04:52 | INFO    | 18 of 35 PASS not_null_stg_pull_requests_state ................................. [PASS in 0.71s]
23:04:52 | INFO    | 22 of 35 START test not_null_stg_releases_release_id ........................... [RUN]
23:04:52 | INFO    | 21 of 35 PASS not_null_stg_releases_published_at ............................... [PASS in 0.66s]
23:04:52 | INFO    | 23 of 35 START test unique_stg_releases_release_id ............................. [RUN]
23:04:52 | INFO    | 19 of 35 PASS relationships_stg_pr_reviews_pr_key__pr_key__ref_stg_pull_requests_  [PASS in 0.73s]
23:04:52 | INFO    | 20 of 35 PASS unique_stg_pull_requests_pr_key .................................. [PASS in 0.82s]
23:04:52 | INFO    | 23 of 35 PASS unique_stg_releases_release_id ................................... [PASS in 0.19s]
23:04:52 | INFO    | 24 of 35 START sql table model main.fct_pull_requests .......................... [RUN]
23:04:53 | INFO    | 22 of 35 PASS not_null_stg_releases_release_id ................................. [PASS in 0.45s]
23:04:53 | INFO    | 25 of 35 START sql table model main.fct_releases ............................... [RUN]
23:04:54 | INFO    | 25 of 35 OK created sql table model main.fct_releases .......................... [OK in 0.47s]
23:04:54 | INFO    | 26 of 35 START test not_null_fct_releases_release_id ........................... [RUN]
23:04:54 | INFO    | 27 of 35 START test unique_fct_releases_release_id ............................. [RUN]
23:04:54 | INFO    | 27 of 35 PASS unique_fct_releases_release_id ................................... [PASS in 0.87s]
23:04:54 | INFO    | 26 of 35 PASS not_null_fct_releases_release_id ................................. [PASS in 0.98s]
23:04:54 | INFO    | 24 of 35 OK created sql table model main.fct_pull_requests ..................... [OK in 1.78s]
23:04:55 | INFO    | 28 of 35 START test not_null_fct_pull_requests_pr_key .......................... [RUN]
23:04:55 | INFO    | 29 of 35 START test unique_fct_pull_requests_pr_key ............................ [RUN]
23:04:55 | INFO    | 29 of 35 PASS unique_fct_pull_requests_pr_key .................................. [PASS in 0.23s]
23:04:55 | INFO    | 28 of 35 PASS not_null_fct_pull_requests_pr_key ................................ [PASS in 0.30s]
23:04:55 | INFO    | 30 of 35 START sql table model main.mart_repo_monthly .......................... [RUN]
23:04:55 | INFO    | 30 of 35 OK created sql table model main.mart_repo_monthly ..................... [OK in 0.43s]
23:04:55 | INFO    | 31 of 35 START test not_null_mart_repo_monthly_repo_month ...................... [RUN]
23:04:55 | INFO    | 32 of 35 START test unique_mart_repo_monthly_repo_month ........................ [RUN]
23:04:55 | INFO    | 31 of 35 PASS not_null_mart_repo_monthly_repo_month ............................ [PASS in 0.28s]
23:04:55 | INFO    | 32 of 35 PASS unique_mart_repo_monthly_repo_month .............................. [PASS in 0.37s]
23:04:55 | INFO    | 33 of 35 START sql table model main.mart_health_inputs ......................... [RUN]
23:04:56 | INFO    | Finished in state Completed()
23:04:56 | INFO    | 33 of 35 OK created sql table model main.mart_health_inputs .................... [OK in 0.36s]
23:04:56 | INFO    | 34 of 35 START test not_null_mart_health_inputs_repo ........................... [RUN]
23:04:56 | INFO    | 35 of 35 START test unique_mart_health_inputs_repo ............................. [RUN]
23:04:56 | INFO    | 35 of 35 PASS unique_mart_health_inputs_repo ................................... [PASS in 0.27s]
23:04:56 | INFO    | 34 of 35 PASS not_null_mart_health_inputs_repo ................................. [PASS in 0.45s]
23:04:57 | INFO    | Finished in state Completed()
23:04:57 | INFO    | Finished in state Completed()
23:04:58 | INFO    | Finished in state Completed()
23:04:58 | INFO    | Finished in state Completed()
23:04:58 | INFO    | Finished in state Completed()
23:04:58 | INFO    | Finished in state Completed()
23:04:58 | INFO    | Finished in state Completed()
23:04:58 | INFO    | Finished in state Completed()
23:04:58 | INFO    | Finished in state Completed()
23:04:58 | INFO    | Finished in state Completed()
23:04:58 | INFO    | Finished in state Completed()
23:04:59 | INFO    | Finished in state Completed()
23:04:59 | INFO    | Finished in state Completed()
23:04:59 | INFO    | Finished in state Completed()
23:04:59 | INFO    | Finished in state Completed()
23:04:59 | INFO    | Finished in state Completed()
23:04:59 | INFO    | Finished running 4 table models, 27 data tests, 4 view models in 0 hours 0 minutes and 8.46 seconds (8.46s).
23:04:59 | INFO    | Finished in state Completed()
23:04:59 | INFO    | Finished in state Completed()
23:04:59 | INFO    | Finished in state Completed()
23:04:59 | INFO    | Finished in state Completed()
23:04:59 | INFO    | Finished in state Completed()
23:04:59 | INFO    | Finished in state Completed()
23:04:59 | INFO    | Finished in state Completed()
23:04:59 | INFO    | Finished in state Completed()
23:04:59 | INFO    | Finished in state Completed()
23:04:59 | INFO    | Finished in state Completed()
23:04:59 | INFO    | Finished in state Completed()
23:05:00 | INFO    | Finished in state Completed()
23:05:00 | INFO    | Finished in state Completed()
23:05:00 | INFO    | Finished in state Completed()
23:05:00 | INFO    | Completed successfully
23:05:00 | INFO    | Finished in state Completed()
23:05:00 | INFO    | Finished in state Completed()
23:05:00 | INFO    | Finished in state Completed()
23:05:00 | INFO    | Finished in state Completed()
23:05:00 | INFO    | Done. PASS=35 WARN=0 ERROR=0 SKIP=0 NO-OP=0 REUSED=0 TOTAL=35
23:05:00 | INFO    | SUCCESS stg_pr_reviews                                          0.23s
23:05:00 | INFO    | SUCCESS stg_commits                                             0.25s
23:05:00 | INFO    | SUCCESS stg_pull_requests                                       0.26s
23:05:00 | INFO    | SUCCESS stg_releases                                            0.24s
23:05:00 | INFO    | PASS   not_null_stg_pr_reviews_review_id                       0.07s
23:05:00 | INFO    | PASS   not_null_stg_pr_reviews_pr_key                          0.38s
23:05:00 | INFO    | PASS   not_null_stg_pr_reviews_state                           0.43s
23:05:00 | INFO    | PASS   not_null_stg_pr_reviews_submitted_at                    0.38s
23:05:00 | INFO    | PASS   accepted_values_stg_pr_reviews_state__APPROVED__CHANGES_REQUESTED__COMMENTED__DISMISSED 0.58s
23:05:00 | INFO    | PASS   unique_stg_pr_reviews_review_id                         0.36s
23:05:00 | INFO    | PASS   not_null_stg_commits_commit_key                         0.30s
23:05:00 | INFO    | PASS   unique_stg_commits_commit_key                           0.29s
23:05:00 | INFO    | PASS   accepted_values_stg_pull_requests_state__open__closed   1.17s
23:05:00 | INFO    | PASS   not_null_stg_pull_requests_created_at                   1.92s
23:05:00 | INFO    | PASS   not_null_stg_pull_requests_pr_key                       0.99s
23:05:00 | INFO    | PASS   assert_review_after_pr_created                          2.04s
23:05:00 | INFO    | PASS   assert_pr_closed_after_created                          2.12s
23:05:00 | INFO    | PASS   not_null_stg_pull_requests_state                        0.71s
23:05:00 | INFO    | PASS   not_null_stg_releases_published_at                      0.66s
23:05:00 | INFO    | PASS   relationships_stg_pr_reviews_pr_key__pr_key__ref_stg_pull_requests_ 0.73s
23:05:00 | INFO    | PASS   unique_stg_pull_requests_pr_key                         0.82s
23:05:00 | INFO    | PASS   unique_stg_releases_release_id                          0.19s
23:05:00 | INFO    | PASS   not_null_stg_releases_release_id                        0.45s
23:05:00 | INFO    | SUCCESS fct_releases                                            0.47s
23:05:00 | INFO    | PASS   unique_fct_releases_release_id                          0.87s
23:05:00 | INFO    | PASS   not_null_fct_releases_release_id                        0.98s
23:05:00 | INFO    | SUCCESS fct_pull_requests                                       1.78s
23:05:00 | INFO    | PASS   unique_fct_pull_requests_pr_key                         0.23s
23:05:00 | INFO    | PASS   not_null_fct_pull_requests_pr_key                       0.30s
23:05:00 | INFO    | SUCCESS mart_repo_monthly                                       0.43s
23:05:00 | INFO    | PASS   not_null_mart_repo_monthly_repo_month                   0.28s
23:05:00 | INFO    | PASS   unique_mart_repo_monthly_repo_month                     0.37s
23:05:00 | INFO    | SUCCESS mart_health_inputs                                      0.36s
23:05:00 | INFO    | PASS   unique_mart_health_inputs_repo                          0.27s
23:05:00 | INFO    | PASS   not_null_mart_health_inputs_repo                        0.45s
23:05:00 | INFO    | dbt build finished: {'success': 8, 'pass': 27}
23:05:00 | INFO    | Finished in state Completed()
23:05:02 | INFO    | files -> raw_commits: dask/dask 1,371 distinct ids in files, 0 missing
23:05:02 | INFO    | files -> raw_pull_requests: dask/dask 1,500 distinct ids in files, 0 missing
23:05:02 | INFO    | files -> raw_releases: dask/dask 44 distinct ids in files, 0 missing
23:05:02 | INFO    | files -> raw_pr_reviews: dask/dask 1,985 distinct ids in files, 0 missing
23:05:02 | INFO    | files -> raw_commits: plotly/plotly.py 2,827 distinct ids in files, 0 missing
23:05:02 | INFO    | files -> raw_pull_requests: plotly/plotly.py 900 distinct ids in files, 0 missing
23:05:02 | INFO    | files -> raw_releases: plotly/plotly.py 109 distinct ids in files, 0 missing
23:05:02 | INFO    | files -> raw_pr_reviews: plotly/plotly.py 1,592 distinct ids in files, 0 missing
23:05:02 | INFO    | files -> raw_commits: scikit-learn/scikit-learn 3,351 distinct ids in files, 0 missing
23:05:02 | INFO    | files -> raw_pull_requests: scikit-learn/scikit-learn 6,400 distinct ids in files, 0 missing
23:05:02 | INFO    | files -> raw_releases: scikit-learn/scikit-learn 51 distinct ids in files, 0 missing
23:05:02 | INFO    | files -> raw_pr_reviews: scikit-learn/scikit-learn 18,294 distinct ids in files, 0 missing
23:05:02 | INFO    | raw_commits 7,549 rows - 0 dropped by design = 7,549; stg_commits has 7,549
23:05:02 | INFO    | raw_pull_requests 8,800 rows - 0 dropped by design = 8,800; stg_pull_requests has 8,800
23:05:02 | INFO    | raw_pr_reviews 21,871 rows - 0 dropped by design = 21,871; stg_pr_reviews has 21,871
23:05:02 | INFO    | raw_releases 204 rows - 0 dropped by design = 204; stg_releases has 204
23:05:02 | INFO    | Data-loss checks passed: files -> raw tables -> staging models reconcile
23:05:02 | INFO    | Complete months checked per repo: 34; months with no commits: 1
23:05:02 | WARNING | WARNING: dask/dask has no commits in 2026-10. Not failing the flow: an empty complete month means the repo was inactive (GitHub returned no commits), not that data was lost.
23:05:02 | INFO    | Time-to-merge outliers (cutoff: merged > 365 days after opening):
                     repo  pr_number    created     merged  days_to_merge
scikit-learn/scikit-learn      28464 2024-02-19 2026-04-06          777.0
scikit-learn/scikit-learn      29026 2024-05-15 2026-04-09          694.0
scikit-learn/scikit-learn      28760 2024-04-03 2026-02-19          687.0
scikit-learn/scikit-learn      29532 2024-07-21 2026-04-09          627.0
scikit-learn/scikit-learn      29499 2024-07-16 2026-04-03          626.0
scikit-learn/scikit-learn      29641 2024-08-08 2026-03-03          571.0
scikit-learn/scikit-learn      28043 2024-01-02 2025-06-26          541.0
scikit-learn/scikit-learn      29661 2024-08-12 2026-01-06          512.0
scikit-learn/scikit-learn      30869 2025-02-20 2026-07-06          501.0
scikit-learn/scikit-learn      29155 2024-06-01 2025-10-06          492.0
         plotly/plotly.py       5232 2025-06-17 2026-10-22          492.0
scikit-learn/scikit-learn      31413 2025-05-22 2026-09-22          488.0
scikit-learn/scikit-learn      30859 2025-02-19 2026-05-19          454.0
scikit-learn/scikit-learn      28971 2024-05-07 2025-07-31          450.0
scikit-learn/scikit-learn      29097 2024-05-24 2025-08-12          445.0
scikit-learn/scikit-learn      28755 2024-04-02 2025-06-18          442.0
scikit-learn/scikit-learn      29307 2024-06-19 2025-09-02          440.0
scikit-learn/scikit-learn      30508 2024-12-19 2026-02-23          432.0
         plotly/plotly.py       5311 2025-08-08 2026-10-09          427.0
         plotly/plotly.py       5262 2025-07-03 2026-09-02          426.0
         plotly/plotly.py       5310 2025-08-07 2026-10-07          426.0
scikit-learn/scikit-learn      29022 2024-05-14 2025-07-01          413.0
         plotly/plotly.py       5285 2025-07-18 2026-08-31          409.0
scikit-learn/scikit-learn      32042 2025-08-28 2026-10-09          407.0
scikit-learn/scikit-learn      31127 2025-04-01 2026-05-07          400.0
scikit-learn/scikit-learn      29310 2024-06-20 2025-07-25          400.0
scikit-learn/scikit-learn      28559 2024-03-01 2025-03-27          391.0
scikit-learn/scikit-learn      30134 2024-10-22 2025-11-05          379.0
scikit-learn/scikit-learn      30751 2025-02-02 2026-02-06          369.0
23:05:02 | INFO    | Effect of those outliers on merge-time statistics (hours):
                     repo  median_h_all  median_h_without  p90_h_all  p90_h_without
                dask/dask          12.3              12.3      217.0          217.0
         plotly/plotly.py          40.6              38.4     1130.0         1052.0
scikit-learn/scikit-learn          36.1              35.3      839.0          778.0
23:05:03 | INFO    | Weekly-commit outliers (cutoff: weekly commits > Q3 + 3 x IQR per repo):
                     repo       week  commits  bot_commits  authors  fence
                dask/dask 2024-01-08       77            0        7   42.0
                dask/dask 2024-01-15       75            0        6   42.0
                dask/dask 2024-01-29       45            0        8   42.0
                dask/dask 2024-03-04       43            1        9   42.0
         plotly/plotly.py 2024-10-21       98            0        6   85.0
scikit-learn/scikit-learn 2025-10-06       83            0       44   53.0
23:05:03 | INFO    | Effect of those weeks on commits_per_week:
                     repo  per_week_all  per_week_without
                dask/dask          9.25              7.63
         plotly/plotly.py         19.04             18.37
scikit-learn/scikit-learn         22.62             22.06
23:05:03 | INFO    | Outlier treatment: KEEP all flagged records (no capping or dropping). They are real events, not errors: impossible dates are already rejected by the dbt singular tests, and the flagged weeks are human commits (see bot_commits). Slow merges are evidence about health, so dropping them would flatter the repos that have them. Scoring uses medians and shares, which these records barely move (see the with/without tables); capping would also distort the reported 90th percentiles.
23:05:03 | INFO    | Descriptive statistics (hours; medians and 90th percentiles because durations are right-skewed; unreviewed and unmerged PRs are excluded from their duration):
                     repo  prs  review_h_median  review_h_p90  merge_h_median  merge_h_p90  commits_per_week  releases_per_year
                dask/dask 1226             12.3         211.5            12.3        216.8              9.25              15.50
         plotly/plotly.py  685             16.1         693.2            40.6       1130.2             19.04              10.21
scikit-learn/scikit-learn 5219             13.1         274.4            36.1        838.8             22.62               5.28
23:05:03 | INFO    | Finished in state Completed()
23:05:03 | INFO    | Metrics and weights (rank-sum weights from the dimension order of ASSESSING-HEALTH.md):
       dimension weight                       metric healthier_if                                                                     definition
  responsiveness  28.6% median_hours_to_first_review        lower   Median hours from PR creation to the first review not by the author or a bot
  responsiveness  28.6%       pct_reviewed_within_7d       higher           Share of PRs (opened 7+ days before run time) reviewed within 7 days
  responsiveness  28.6%     pct_merged_with_approval       higher               Share of merged PRs with an approving non-author, non-bot review
contributor_base  23.8%             top_author_share        lower                Share of merged PRs written by the most prolific non-bot author
        activity  19.0%             commit_trend_pct       higher Trend: slope of monthly commits over complete months / average monthly commits
 release_cadence  14.3%            releases_per_year       higher                                      Published releases per year of the window
 release_cadence  14.3%               release_gap_cv        lower                  Regularity: coefficient of variation of days between releases
         backlog   9.5%               pct_open_stale        lower                                Share of open PRs with no activity in 180+ days
      throughput   4.8%                   merge_rate       higher                                        Merged / (merged + closed unmerged) PRs
      throughput   4.8%        median_hours_to_merge        lower                                         Median hours from PR creation to merge
23:05:03 | INFO    | Raw metric values (spread_vs_mean = range / |mean|; min-max stretches every metric to 0-1, so small spreads are magnified):
repo                          dask/dask  plotly/plotly.py  scikit-learn/scikit-learn spread_vs_mean
median_hours_to_first_review       12.3             16.13                      13.06            28%
pct_reviewed_within_7d           0.5543            0.5463                     0.6399            16%
pct_merged_with_approval         0.7624            0.9191                     0.9884            25%
top_author_share                 0.2831            0.3433                     0.1511            74%
commit_trend_pct               -0.07549         -0.006525                  -0.009497           226%
releases_per_year                  15.5             10.21                      5.283            99%
release_gap_cv                   0.9426            0.6859                     0.6577            37%
pct_open_stale                    0.214            0.1573                     0.3307            74%
merge_rate                       0.8744            0.7886                     0.6933            23%
median_hours_to_merge             12.31             40.61                       36.1            95%
23:05:03 | INFO    | Min-max metric scores (1 = best of the three, 0 = worst):
repo                          dask/dask  plotly/plotly.py  scikit-learn/scikit-learn
median_hours_to_first_review       1.00              0.00                       0.80
pct_reviewed_within_7d             0.09              0.00                       1.00
pct_merged_with_approval           0.00              0.69                       1.00
top_author_share                   0.31              0.00                       1.00
commit_trend_pct                   0.00              1.00                       0.96
releases_per_year                  1.00              0.48                       0.00
release_gap_cv                     0.00              0.90                       1.00
pct_open_stale                     0.67              1.00                       0.00
merge_rate                         1.00              0.53                       0.00
median_hours_to_merge              1.00              0.00                       0.16
23:05:03 | INFO    | Health ranking (score and subscores on 0-1):
 rank                      repo  health_score  responsiveness  contributor_base  activity  release_cadence  backlog  throughput
    1 scikit-learn/scikit-learn         0.762           0.934             1.000     0.957            0.500    0.000       0.080
    2          plotly/plotly.py         0.463           0.231             0.000     1.000            0.692    1.000       0.263
    3                 dask/dask         0.361           0.362             0.313     0.000            0.500    0.673       1.000
23:05:03 | INFO    | Sensitivity of the ranking:
                         scenario                                 order (healthiest first)
chosen: min-max, rank-sum weights scikit-learn/scikit-learn > plotly/plotly.py > dask/dask
        z-score, rank-sum weights scikit-learn/scikit-learn > plotly/plotly.py > dask/dask
           rank, rank-sum weights scikit-learn/scikit-learn > dask/dask > plotly/plotly.py
           min-max, equal weights scikit-learn/scikit-learn > plotly/plotly.py > dask/dask
  min-max, without responsiveness scikit-learn/scikit-learn > plotly/plotly.py > dask/dask
min-max, without contributor_base scikit-learn/scikit-learn > plotly/plotly.py > dask/dask
        min-max, without activity scikit-learn/scikit-learn > dask/dask > plotly/plotly.py
 min-max, without release_cadence scikit-learn/scikit-learn > plotly/plotly.py > dask/dask
         min-max, without backlog scikit-learn/scikit-learn > plotly/plotly.py > dask/dask
      min-max, without throughput scikit-learn/scikit-learn > plotly/plotly.py > dask/dask
23:05:03 | INFO    | Context, not scored: bus factor (fewest non-bot authors making up 50% of merged PRs). It is a raw count, so the score uses top_author_share, which orders repos the same way:
                     repo  bus_factor
                dask/dask           3
         plotly/plotly.py           2
scikit-learn/scikit-learn           8
23:05:03 | INFO    | Wrote health_ranking (3 rows) and health_metric_scores (30 rows)
23:05:03 | INFO    | Finished in state Completed()
23:05:06 | INFO    | Saved plots/1_dimension_profile.png
23:05:06 | INFO    | Saved plots/2_monthly_trends.png
23:05:06 | INFO    | Saved plots/3_review_vs_merge.png
23:05:06 | INFO    | Finished in state Completed()
23:05:06 | INFO    | Flow complete
23:05:06 | INFO    | Finished in state Completed()
```

</details>

---

# Prefect Deployments

All previous in-class examples of Prefect flows have run (executed) on student laptops, while their logging and output has been visible through the SDS Prefect server https://sds-prefect.pods.uvarc.io/.

However, an advanced feature of Prefect is that it can run scheduled or "detached" flows on the server itself. 

Here's how to set that up and enable it:

## Blocks / Secrets

1. Keep your entire flow script and all related files in a single repository. You will need the repo URL as part of the deployment.
2. Any private ENV variables your script depends on (such as your `GH_PAT`) must first be published to the Prefect Server as "Blocks" (i.e. a feature that can store secret variables you can call within your code).
   1. Go to https://sds-prefect.pods.uvarc.io/v2/blocks
   2. Select "+ New storage block"
   3. Select "Secret" (a generic secret), then "Create"
   4. Give the block a unique **name**, using your computing ID, such as `nem2p-pat` (lowercase letters, numbers, and dashes only). The value should be of the "password" type and contain the actual value of your PAT.
   5. Click "Save".
3. To use a Prefect Block within your flow, use this syntax:

    ```
    from prefect.blocks.system import Secret

    my_secret = Secret.load("nem2p-pat")

    # Access the stored secret in a reusable object
    secret = my_secret.get()
    ```

## Deployments

See the [reference example](https://gist.github.com/nmagee/177f916afefbc7ae5bcfa7e213ca5dd9) for all details and setup, but the crux is found in the `__main__` handler at the bottom:

```
if __name__ == "__main__":
    # runs midnight Eastern on the 28th of every month
    <flow_function_name>.from_source(
        source=GIT_URL,
        entrypoint="main.py:<flow_function_name>",
    ).deploy(
        name="package-health",
        work_pool_name=WORK_POOL,
        schedule=Cron("0 0 28 * *", timezone="America/New_York"),
        job_variables={
            "cpu_request": "2",
            "cpu_limit": "2",
            "memory_request": "2Gi",
            "memory_limit": "4Gi",
        },
    )
```

In the reference example a GitHub Gist repository was used, but any normal GitHub repo will work, using the `https://` prefix with the `.git` suffix.

### Private repositories

If your repo is private, the Prefect worker needs your PAT to clone it. A PAT with no scopes can only read public repositories, so generate a new one that can also read private repositories, and store it in your Secret block in place of the old one:

1. Go to GitHub → Settings → Developer settings → Personal access tokens → **Tokens (classic)** → "Generate new token (classic)".
2. Set an expiration that lasts past the end of the semester (60 days).
3. Check the **`repo`** scope. No other scopes are needed.
4. Copy the token and update the value of your Secret block (e.g. `nem2p-pat`).

A fine-grained token also works if you prefer narrower access: grant it access to your project repository with **Contents: Read-only** permission.

Instead of passing `GIT_URL` as a plain string, wrap it in a `GitRepository` object and pass your Secret block as the credential:

```
from prefect.blocks.system import Secret
from prefect.runner.storage import GitRepository

# be sure to use your PAT block below
if __name__ == "__main__":
    <flow_function_name>.from_source(
        source=GitRepository(
            url=GIT_URL,
            branch="main",
            credentials={"access_token": Secret.load("nem2p-pat")},
        ),
        entrypoint="main.py:<flow_function_name>",
    ).deploy(
        ...  # same deploy() arguments as above
    )
```

Pass the loaded `Secret` block itself, not `Secret.load(...).get()`. The deployment then stores only a reference to the block, and the worker fetches the token at run time, so the PAT is never written into the deployment's configuration.

The entrypoint should be the filename+primary flow function name, like this:

    main.py:package_health_flow

Keep the following values as written above:

- `WORK_POOL = "uvasds-k8s-pool"`
- `job_variables` and its values

To publish your deployment once written (and the entire code including your GIT_URL is correct and its content up-to-date), run this command from your project, pointing at the flow's entrypoint:

    prefect deploy ./main.py:<flow_function_name> \
        --name nem2p-deployment \
        --pool uvasds-k8s-pool

## Test your deployment

You should see your deployment listed in https://sds-prefect.pods.uvarc.io/v2/deployments

Select it to see details and any previous runs. Use the blue "Run" button in the upper-right to trigger a run, which you can then follow like any other run.

**For this project, trigger your deployment manually once.** The first scheduled run may not fall before the due date, so a manual run from the "Run" button is what you submit. Copy its log into `DEPLOYMENTS.md` along with your deployment command.

See the [NYC-Taxi-Monthly](https://sds-prefect.pods.uvarc.io/v2/deployments/deployment/987975de-1d75-48d3-810e-251d9e077b16?tab=Runs) sample deployment and try running it for yourself.

The savvy BSDS student will recognize that some outputs such as plots will not be available since they are built into the remote environment executing the code. This is okay ;^)

(In production the plots would be copied off to remote storage like S3, etc.)
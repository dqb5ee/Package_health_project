# Run evidence (2026-10-28)

## Task 1: resume after interruption

### Run 1: full fetch, interrupted with Ctrl-C (flow run `polar-crab`)

```
17:00:11.650 | INFO    | Task run 'extract-7fd' - No data/raw yet: first run, fetching the full window
17:00:35.370 | INFO    | Task run 'fetch_endpoint-9d5' - scikit-learn/scikit-learn commits: 3,340 records in 34 pages (34 fetched, 0 already on disk)
17:02:10.484 | INFO    | Task run 'fetch_endpoint-db0' - scikit-learn/scikit-learn pulls: 6,300 records in 63 pages (63 fetched, 0 already on disk)
17:02:11.142 | INFO    | Task run 'fetch_reviews-dbf' - scikit-learn/scikit-learn: fetching reviews for 5180 PRs created since 2024-01-01
17:05:54.253 | INFO    | Task run 'fetch_reviews-dbf' - scikit-learn/scikit-learn reviews: 500/5180 PRs done
17:09:34.002 | INFO    | Task run 'fetch_reviews-dbf' - scikit-learn/scikit-learn reviews: 1000/5180 PRs done
^C17:11:59.363 | ERROR   | Task run 'fetch_reviews-dbf' - Crash detected! Execution was aborted by an interrupt signal.
17:12:00.348 | INFO    | Flow run 'polar-crab' - Finished in state Crashed('Execution was aborted by an interrupt signal.')
```

### Run 2: resumed (flow run `heavenly-moth`)

```
17:12:26.082 | INFO    | Task run 'extract-049' - No _LOADED marker: resuming, pages already on disk will be skipped
17:12:26.213 | INFO    | Task run 'fetch_endpoint-b19' - scikit-learn/scikit-learn commits: 3,340 records in 34 pages (0 fetched, 34 already on disk)
17:12:26.861 | INFO    | Task run 'fetch_endpoint-6b1' - scikit-learn/scikit-learn pulls: 6,300 records in 63 pages (0 fetched, 63 already on disk)
17:12:27.456 | INFO    | Task run 'fetch_reviews-736' - scikit-learn/scikit-learn: fetching reviews for 5180 PRs created since 2024-01-01
17:12:27.562 | INFO    | Task run 'fetch_reviews-736' - scikit-learn/scikit-learn reviews: 500/5180 PRs done
17:12:27.677 | INFO    | Task run 'fetch_reviews-736' - scikit-learn/scikit-learn reviews: 1000/5180 PRs done
```

The ~1,100 review pages landed before the interrupt were reused from disk in 0.2 s
with no API requests; fetching resumed at the first missing page.

The resumed run finished at 17:57:20 after one rate-limit pause:

```
17:35:46.085 | INFO    | Task run 'extract-049' - Rate limit: 20 requests left, sleeping 5m 46s until 17:41:28
17:43:41.979 | INFO    | Task run 'fetch_reviews-736' - scikit-learn/scikit-learn reviews: 18,216 records in 5185 pages (3844 fetched, 1341 already on disk)
17:57:20.638 | INFO    | Task run 'extract-049' - API odometer: 5,806 requests this run
```

## Request counts: full vs. incremental

| Run | API requests |
| --- | --- |
| Full run (window 2024-01-01 → 2026-10-28, all 3 repos) | 7,244 (1,438 before the interrupt + 5,806 resumed; one landed page file per request) |
| Incremental run (from `_load_state` watermarks) | 13 |

Incremental run log:

```
scikit-learn/scikit-learn: commits since 2026-10-25T13:07:43Z, PRs updated since 2026-10-28T21:40:21Z
scikit-learn/scikit-learn: fetching reviews for 1 PRs created since 2024-01-01 and updated since 2026-10-28T21:40:21Z
dask/dask: commits since 2026-09-26T10:11:02Z, PRs updated since 2026-10-28T08:48:36Z
plotly/plotly.py: commits since 2026-10-25T16:35:17Z, PRs updated since 2026-10-28T19:19:04Z
API odometer: 13 requests this run
```

## Task 2: loading the same files twice

First load (flow run `industrious-chameleon`) and a second `load` on the same files:

```
17:58:25 | raw_commits: 7,531 records in files, rows 0 before -> 7,531 after
17:58:25 | raw_pull_requests: 8,500 records in files, rows 0 before -> 8,500 after
17:58:25 | raw_pr_reviews: 21,787 records in files, rows 0 before -> 21,787 after
17:58:25 | raw_releases: 204 records in files, rows 0 before -> 204 after

17:58:57 | raw_commits: 7,531 records in files, rows 7,531 before -> 7,531 after
17:58:57 | raw_pull_requests: 8,500 records in files, rows 8,500 before -> 8,500 after
17:58:57 | raw_pr_reviews: 21,787 records in files, rows 21,787 before -> 21,787 after
17:58:57 | raw_releases: 204 records in files, rows 204 before -> 204 after
```

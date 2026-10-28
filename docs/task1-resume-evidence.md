# Task 1 resume evidence (2026-10-28)

## Run 1: full fetch, interrupted with Ctrl-C (flow run `polar-crab`)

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

## Run 2: resumed (flow run `heavenly-moth`)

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

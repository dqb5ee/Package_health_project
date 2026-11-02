"""Tests for GraphQL ingestion against a fake GitHub GraphQL API (no network)."""

import json
import logging
from datetime import UTC, datetime

import duckdb
import httpx
import pytest

from pipeline.github import GitHubClient
from pipeline.graphql import (
    PULLS_PATH,
    PULLS_QUERY,
    fetch_graphql_pages,
    fetch_pulls_and_reviews,
    rest_pull,
    rest_user,
)
from pipeline.load import load_all

LOGGER = logging.getLogger("test")


def pr(number, updated="2026-10-01T00:00:00Z", reviews=(), more_reviews=False):
    return {
        "number": number,
        "state": "MERGED",
        "createdAt": "2026-09-01T00:00:00Z",
        "updatedAt": updated,
        "closedAt": "2026-09-02T00:00:00Z",
        "mergedAt": "2026-09-02T00:00:00Z",
        "author": {"login": "alice", "__typename": "User"},
        "reviews": {
            "pageInfo": {"hasNextPage": more_reviews, "endCursor": "r1" if more_reviews else None},
            "nodes": [
                {
                    "databaseId": rid,
                    "state": "APPROVED",
                    "submittedAt": "2026-09-01T12:00:00Z",
                    "author": {"login": "dependabot", "__typename": "Bot"},
                }
                for rid in reviews
            ],
        },
    }


def fake_graphql(pages: dict, overflow: dict | None = None, calls: list | None = None):
    """Serve `pages` keyed by cursor (None = first page); `overflow` by PR number."""

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        variables = body["variables"]
        if calls is not None:
            calls.append(variables)
        rate = {"cost": 1, "remaining": 4000, "resetAt": "2099-01-01T00:00:00Z"}
        if "number" in variables:
            nodes = overflow[variables["number"]]
            reviews = {"pageInfo": {"hasNextPage": False, "endCursor": None}, "nodes": nodes}
            data = {"rateLimit": rate, "repository": {"pullRequest": {"reviews": reviews}}}
        else:
            nodes, next_cursor = pages[variables["after"]]
            info = {"hasNextPage": next_cursor is not None, "endCursor": next_cursor}
            data = {
                "rateLimit": rate,
                "repository": {"pullRequests": {"pageInfo": info, "nodes": nodes}},
            }
        return httpx.Response(200, json={"data": data})

    return handler


def client_for(handler) -> GitHubClient:
    http = httpx.Client(transport=httpx.MockTransport(handler))
    return GitHubClient("fake", LOGGER, http=http, sleep=lambda s: None)


PAGES = {None: ([pr(3), pr(2)], "c1"), "c1": ([pr(1)], None)}


def test_cursor_pagination_lands_one_file_per_page_and_tracks_points(tmp_path):
    client = client_for(fake_graphql(PAGES))
    summary = fetch_graphql_pages(
        client,
        "o/r",
        "pulls_graphql",
        PULLS_QUERY,
        {"owner": "o", "name": "r"},
        PULLS_PATH,
        tmp_path,
    )
    assert summary["pages"] == 2 and summary["records"] == 3 and client.requests == 2
    assert client.graphql_points == 2  # summed from the rateLimit field
    first = json.loads((tmp_path / "page_0001.json").read_text())
    assert first["next_url"] == "c1" and "data" in first["data"]  # unmodified response body


def test_resume_reuses_landed_pages_without_requests(tmp_path):
    args = ("o/r", "pulls_graphql", PULLS_QUERY, {"owner": "o", "name": "r"}, PULLS_PATH, tmp_path)
    fetch_graphql_pages(client_for(fake_graphql(PAGES)), *args)
    calls = []
    summary = fetch_graphql_pages(client_for(fake_graphql(PAGES, calls=calls)), *args)
    assert calls == [] and summary["skipped"] == 2


def test_stops_once_a_page_ends_before_the_cutoff(tmp_path):
    pages = {None: ([pr(3, "2026-10-05T00:00:00Z"), pr(2, "2025-01-01T00:00:00Z")], "c1")}
    client = client_for(fake_graphql(pages))  # would fail if it asked for page c1
    cutoff = datetime(2026, 1, 1, tzinfo=UTC)
    summaries = fetch_pulls_and_reviews(client, "o/r", tmp_path, cutoff)
    assert summaries["pulls"]["pages"] == 1 and client.requests == 1


def test_reviews_beyond_the_first_100_are_fetched_with_a_follow_up_query(tmp_path):
    pages = {None: ([pr(7, reviews=[1, 2], more_reviews=True)], None)}
    overflow = {
        7: [
            {
                "databaseId": 3,
                "state": "COMMENTED",
                "submittedAt": "2026-09-03T00:00:00Z",
                "author": None,
            }
        ]
    }
    calls = []
    client = client_for(fake_graphql(pages, overflow, calls))
    summaries = fetch_pulls_and_reviews(client, "o/r", tmp_path, datetime(2024, 1, 1, tzinfo=UTC))
    assert summaries["reviews"]["records"] == 3
    assert calls[1] == {"owner": "o", "name": "r", "number": 7, "after": "r1"}


def test_rate_limited_query_waits_and_retries():
    responses = iter(
        [
            httpx.Response(
                200, json={"errors": [{"type": "RATE_LIMITED", "message": "slow down"}]}
            ),
            httpx.Response(
                200,
                json={
                    "data": {
                        "rateLimit": {"cost": 1, "remaining": 10, "resetAt": "2099-01-01T00:00:00Z"}
                    }
                },
            ),
        ]
    )
    sleeps = []
    http = httpx.Client(transport=httpx.MockTransport(lambda r: next(responses)))
    client = GitHubClient("fake", LOGGER, http=http, sleep=sleeps.append)
    client.post_graphql("query { rateLimit { cost } }", {})
    assert len(sleeps) == 1 and client.requests == 2


def test_other_graphql_errors_fail_with_context():
    http = httpx.Client(
        transport=httpx.MockTransport(
            lambda r: httpx.Response(200, json={"errors": [{"message": "Bad field"}]})
        )
    )
    with pytest.raises(RuntimeError, match="Bad field"):
        GitHubClient("fake", LOGGER, http=http).post_graphql("query {}", {})


def test_translation_matches_rest_shapes():
    assert rest_user({"login": "dependabot", "__typename": "Bot"}) == {
        "login": "dependabot[bot]",
        "type": "Bot",
    }
    assert rest_user(None) is None
    payload = rest_pull(pr(5))
    assert payload["state"] == "closed" and payload["merged_at"] == "2026-09-02T00:00:00Z"
    assert payload["user"] == {"login": "alice", "type": "User"}


def test_graphql_pages_load_into_the_same_raw_tables(tmp_path):
    raw = tmp_path / "raw"
    client = client_for(fake_graphql({None: ([pr(9, reviews=[90, 91])], None)}))
    fetch_pulls_and_reviews(client, "o/r", raw / "o__r", datetime(2024, 1, 1, tzinfo=UTC))
    counts = load_all(tmp_path / "db.duckdb", raw, tmp_path, LOGGER)
    assert counts["raw_pull_requests"] == 1 and counts["raw_pr_reviews"] == 2
    with duckdb.connect(str(tmp_path / "db.duckdb"), read_only=True) as con:
        url, login = con.execute(
            "select payload->>'pull_request_url', payload->>'$.user.login' from raw_pr_reviews"
            " limit 1"
        ).fetchone()
    assert url.endswith("/repos/o/r/pulls/9") and login == "dependabot[bot]"

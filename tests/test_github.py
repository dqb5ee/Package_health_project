"""Tests for pipeline.github against a fake GitHub (no network, no quota)."""

import json
import logging
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import httpx
import pytest

from pipeline.github import (
    RATE_LIMIT_BUFFER,
    GitHubClient,
    TransientHTTPError,
    fetch_paginated,
    page_path,
)

LOGGER = logging.getLogger("test")
BASE = "https://api.github.com/repos/o/r/commits?per_page=100"


def paged_handler(n_pages: int, per_page: int = 2, remaining: int = 4000):
    """Fake endpoint with `n_pages` pages linked by rel="next"."""

    def handler(request: httpx.Request) -> httpx.Response:
        page = int(request.url.params.get("page", 1))
        headers = {
            "X-RateLimit-Remaining": str(remaining),
            "X-RateLimit-Reset": str(int(time.time()) + 600),
        }
        if page < n_pages:
            headers["Link"] = f'<{BASE}&page={page + 1}>; rel="next"'
        data = [
            {
                "id": f"{page}-{i}",
                "updated_at": f"2025-0{n_pages - page + 1}-01T00:00:00Z",
            }
            for i in range(per_page)
        ]
        return httpx.Response(200, json=data, headers=headers)

    return handler


def make_client(handler, sleeps: list | None = None) -> GitHubClient:
    http = httpx.Client(transport=httpx.MockTransport(handler))
    sleep = sleeps.append if sleeps is not None else (lambda s: None)
    return GitHubClient("fake-token", LOGGER, http=http, sleep=sleep)


def test_follows_link_header_and_lands_one_file_per_page(tmp_path):
    client = make_client(paged_handler(3))
    summary = fetch_paginated(client, "o/r", "commits", BASE, tmp_path)

    assert summary == {"pages": 3, "records": 6, "fetched": 3, "skipped": 0}
    assert client.requests == 3
    files = sorted(tmp_path.glob("page_*.json"))
    assert [f.name for f in files] == [
        "page_0001.json",
        "page_0002.json",
        "page_0003.json",
    ]
    first = json.loads(files[0].read_text())
    assert first["repo"] == "o/r" and first["page"] == 1 and first["url"] == BASE
    assert first["next_url"].endswith("page=2")
    assert not list(tmp_path.glob("*.tmp"))


def test_resume_skips_pages_already_on_disk(tmp_path):
    fetch_paginated(make_client(paged_handler(3)), "o/r", "commits", BASE, tmp_path)
    page_path(tmp_path, 3).unlink()  # simulate a run interrupted before page 3

    client = make_client(paged_handler(3))
    summary = fetch_paginated(client, "o/r", "commits", BASE, tmp_path)

    assert client.requests == 1
    assert summary["skipped"] == 2 and summary["fetched"] == 1


def test_half_written_page_is_refetched(tmp_path):
    fetch_paginated(make_client(paged_handler(3)), "o/r", "commits", BASE, tmp_path)
    page_path(tmp_path, 2).write_text('{"repo": "o/r", "da')  # truncated by a crash

    client = make_client(paged_handler(3))
    summary = fetch_paginated(client, "o/r", "commits", BASE, tmp_path)

    assert client.requests == 1 and summary["fetched"] == 1
    assert json.loads(page_path(tmp_path, 2).read_text())["page"] == 2


def test_stop_condition_ends_pagination_early(tmp_path):
    # Pages are newest-updated first: page 1 = May, page 2 = April, page 3 = March...
    def before_april(records: list) -> bool:
        return records[-1]["updated_at"] < "2025-04-01"

    client = make_client(paged_handler(5))
    summary = fetch_paginated(client, "o/r", "pulls", BASE, tmp_path, stop=before_april)
    assert summary["pages"] == 3 and client.requests == 3


def test_sleeps_until_reset_before_next_request_when_budget_is_low(tmp_path):
    sleeps = []
    client = make_client(paged_handler(2, remaining=5), sleeps)
    fetch_paginated(client, "o/r", "commits", BASE, tmp_path)
    # page 1 reports 5 left (<= buffer), so the client waits before requesting page 2
    assert len(sleeps) == 1 and 590 <= sleeps[0] <= 610
    assert client.requests == 2


def test_parallel_threads_share_one_budget():
    """Three threads on one client: the shared limiter keeps the budget above the buffer."""
    state = {"remaining": 40, "lowest_seen": 40}
    lock = threading.Lock()

    def handler(request: httpx.Request) -> httpx.Response:
        with lock:
            state["lowest_seen"] = min(state["lowest_seen"], state["remaining"])
            state["remaining"] -= 1
            headers = {
                "X-RateLimit-Remaining": str(state["remaining"]),
                "X-RateLimit-Reset": str(int(time.time()) + 600),
            }
        return httpx.Response(200, json=[], headers=headers)

    def reset_budget(seconds: float) -> None:  # fake sleep: the window refills
        with lock:
            state["remaining"] = 5000

    client = make_client(handler)
    client.sleep = reset_budget
    with ThreadPoolExecutor(max_workers=3) as pool:
        list(pool.map(lambda _: [client.get(BASE) for _ in range(15)], range(3)))

    assert client.requests == 45
    assert state["lowest_seen"] > RATE_LIMIT_BUFFER - 3  # at most one in-flight per thread


def test_secondary_limit_honors_retry_after_then_raises(tmp_path):
    sleeps = []
    client = make_client(lambda r: httpx.Response(429, headers={"Retry-After": "7"}), sleeps)
    with pytest.raises(TransientHTTPError):
        client.get(BASE)
    assert sleeps == [7]


def test_server_error_is_transient_and_404_is_not():
    with pytest.raises(TransientHTTPError):
        make_client(lambda r: httpx.Response(502)).get(BASE)
    with pytest.raises(RuntimeError, match="404"):
        make_client(lambda r: httpx.Response(404, text="Not Found")).get(BASE)

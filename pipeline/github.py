"""GitHub REST client: rate limiting, error handling, pagination, and landing files."""

import json
import logging
import os
import threading
import time
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path

import httpx

API_URL = "https://api.github.com"
GRAPHQL_URL = f"{API_URL}/graphql"
API_VERSION = "2026-03-10"
PER_PAGE = 100
RATE_LIMIT_BUFFER = 20  # sleep until reset once this few requests remain
DEFAULT_RETRY_AFTER = 60  # seconds to wait on a secondary limit with no Retry-After


class TransientHTTPError(Exception):
    """A failure worth retrying: secondary rate limit, 5xx, network, or truncated body."""


class GitHubClient:
    """Wraps httpx with GitHub auth, a shared rate limiter, and a request odometer.

    One client is shared by every repo's fetch, including when repos are fetched
    in parallel threads, so the limiter state is guarded by a lock: each request
    reserves a slot from the last known budget before it is sent, and once the
    budget is down to RATE_LIMIT_BUFFER every thread waits for the reset.
    """

    def __init__(
        self,
        token: str,
        logger: logging.Logger | logging.LoggerAdapter,
        http: httpx.Client | None = None,
        sleep: Callable[[float], None] = time.sleep,
    ):
        self.http = http or httpx.Client(timeout=30.0, follow_redirects=True)
        self.http.headers.update(
            {
                "Authorization": f"Bearer {token}",
                "Accept": "application/vnd.github+json",
                "X-GitHub-Api-Version": API_VERSION,
            }
        )
        self.logger = logger
        self.sleep = sleep
        self.requests = 0  # odometer: every HTTP request this client sends
        self.graphql_points = 0  # GraphQL budget spent (sum of rateLimit.cost)
        self._lock = threading.Lock()
        self._remaining: int | None = None  # budget left, from the latest response
        self._reset = 0.0  # when the budget refills (Unix time)
        self._announced_reset: float | None = None  # log each pause once, not per thread

    def get(self, url: str) -> httpx.Response:
        """GET a REST URL, waiting out the primary rate limit; raise on errors."""
        return self._request("GET", url)

    def post_graphql(self, query: str, variables: dict) -> dict:
        """POST a GraphQL query and return the response body.

        GraphQL has its own 5,000-point hourly budget (use a separate client for it).
        The budget is tracked from the query's rateLimit field, which reports the
        points left and the reset time; rate-limited queries wait and are retried.
        """
        while True:
            response = self._request(
                "POST", GRAPHQL_URL, json={"query": query, "variables": variables}
            )
            try:
                body = response.json()
            except json.JSONDecodeError as exc:
                raise TransientHTTPError(f"Unparseable GraphQL response: {exc}") from exc
            errors = body.get("errors") or []
            if any(error.get("type") == "RATE_LIMITED" for error in errors):
                self._set_budget(0, time.time() + 60)  # _reserve waits before retrying
                continue
            if errors or not body.get("data"):
                raise RuntimeError(f"GraphQL errors for {variables}: {errors}"[:500])
            rate = body["data"].get("rateLimit")
            if rate:
                reset = datetime.fromisoformat(rate["resetAt"]).timestamp()
                self._set_budget(rate["remaining"], reset)
                with self._lock:
                    self.graphql_points += rate["cost"]
            return body

    def _request(self, method: str, url: str, **kwargs) -> httpx.Response:
        while True:
            self._reserve()
            try:
                response = self.http.request(method, url, **kwargs)
            except httpx.TransportError as exc:
                raise TransientHTTPError(f"Network error for {url}: {exc!r}") from exc
            self._record_budget(response)

            remaining = response.headers.get("X-RateLimit-Remaining")
            if response.status_code in (403, 429) and remaining == "0":
                # Primary limit already exhausted (e.g. another process used the token);
                # _reserve now waits for the reset before retrying
                continue
            if response.status_code in (403, 429) and self._is_secondary_limit(response):
                wait = int(response.headers.get("Retry-After", DEFAULT_RETRY_AFTER))
                self.logger.warning("Secondary rate limit on %s; waiting %ss", url, wait)
                self.sleep(wait)
                raise TransientHTTPError(f"Secondary rate limit ({response.status_code}) on {url}")
            if response.status_code >= 500:
                raise TransientHTTPError(f"GitHub {response.status_code} on {url}")
            if response.status_code >= 400:
                raise RuntimeError(f"GitHub {response.status_code} on {url}: {response.text[:200]}")
            return response

    @staticmethod
    def _is_secondary_limit(response: httpx.Response) -> bool:
        return (
            response.status_code == 429
            or "Retry-After" in response.headers
            or "secondary rate limit" in response.text.lower()
        )

    def _reserve(self) -> None:
        """Take one request from the shared budget, waiting for the reset when it is low.

        The check happens before every request, so the budget never reaches zero, and
        the slot is reserved under the lock so parallel threads cannot overshoot.
        """
        while True:
            with self._lock:
                now = time.time()
                budget_low = self._remaining is not None and self._remaining <= RATE_LIMIT_BUFFER
                if not budget_low or now >= self._reset:
                    if self._remaining is not None:
                        self._remaining -= 1
                    self.requests += 1
                    return
                reset, remaining = self._reset, self._remaining
                announce = self._announced_reset != reset
                self._announced_reset = reset
            wait = reset - now + 5  # small cushion for clock skew
            if announce:
                self.logger.info(
                    "Rate limit: %s requests left, sleeping %dm %02ds until %s",
                    remaining,
                    wait // 60,
                    wait % 60,
                    datetime.fromtimestamp(reset).strftime("%H:%M:%S"),
                )
            self.sleep(wait)
            with self._lock:
                if self._reset == reset:
                    self._remaining = None  # new window; the next response re-reads it

    def _record_budget(self, response: httpx.Response) -> None:
        """Update the shared budget from the rate-limit headers of a response."""
        remaining = response.headers.get("X-RateLimit-Remaining")
        reset = response.headers.get("X-RateLimit-Reset")
        if remaining is not None:
            self._set_budget(int(remaining), float(reset) if reset else time.time() + 60)

    def _set_budget(self, remaining: int, reset: float) -> None:
        with self._lock:
            self._remaining = remaining
            self._reset = reset


# --- landing files -----------------------------------------------------------

LANDED_KEYS = {"repo", "endpoint", "url", "page", "fetched_at", "next_url", "data"}


def page_path(out_dir: Path, page: int, prefix: str = "") -> Path:
    return out_dir / f"{prefix}page_{page:04d}.json"


def read_page(path: Path, logger: logging.Logger | logging.LoggerAdapter) -> dict | None:
    """Return a landed page, or None if it is missing or unreadable (then delete it)."""
    if not path.exists():
        return None
    try:
        landed = json.loads(path.read_text())
    except json.JSONDecodeError as exc:
        landed, problem = None, repr(exc)
    else:
        problem = "missing keys"
    if isinstance(landed, dict) and LANDED_KEYS <= landed.keys():
        return landed
    logger.warning("Discarding unreadable page %s (%s); will re-fetch", path, problem)
    path.unlink()
    return None


def write_page(path: Path, landed: dict) -> None:
    """Write atomically: a crash mid-write leaves only a .tmp file, never a broken page."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(landed))
    os.replace(tmp, path)


def fetch_paginated(
    client: GitHubClient,
    repo: str,
    endpoint: str,
    first_url: str,
    out_dir: Path,
    prefix: str = "",
    stop: Callable[[list], bool] | None = None,
) -> dict:
    """Follow Link rel="next" from first_url, landing one file per page.

    Pages already on disk are reused instead of re-fetched, so an interrupted
    run resumes where it stopped. `stop(records)` ends pagination early after
    a page (used to stop PRs once they fall before the window start).
    """
    url, page = first_url, 1
    summary = {"pages": 0, "records": 0, "fetched": 0, "skipped": 0}
    while url:
        path = page_path(out_dir, page, prefix)
        landed = read_page(path, client.logger)
        if landed is not None and landed["url"] != url:
            # Left over from a run with different settings (e.g. another start date)
            client.logger.warning("Stale page %s (url changed); re-fetching", path)
            landed = None

        if landed is None:
            response = client.get(url)
            try:
                data = response.json()
            except json.JSONDecodeError as exc:
                raise TransientHTTPError(f"Unparseable JSON from {url}: {exc}") from exc
            if not isinstance(data, list):
                raise RuntimeError(f"Expected a JSON list from {url}, got {type(data).__name__}")
            landed = {
                "repo": repo,
                "endpoint": endpoint,
                "url": url,
                "page": page,
                "fetched_at": datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "next_url": response.links.get("next", {}).get("url"),
                "data": data,
            }
            write_page(path, landed)
            summary["fetched"] += 1
        else:
            summary["skipped"] += 1

        summary["pages"] += 1
        summary["records"] += len(landed["data"])
        if stop and stop(landed["data"]):
            break
        url, page = landed["next_url"], page + 1
    return summary

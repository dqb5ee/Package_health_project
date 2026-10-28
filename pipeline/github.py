"""GitHub REST client: rate limiting, error handling, pagination, and landing files."""

import json
import logging
import os
import time
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path

import httpx

API_URL = "https://api.github.com"
API_VERSION = "2026-03-10"
PER_PAGE = 100
RATE_LIMIT_BUFFER = 20  # sleep until reset once this few requests remain
DEFAULT_RETRY_AFTER = 60  # seconds to wait on a secondary limit with no Retry-After


class TransientHTTPError(Exception):
    """A failure worth retrying: secondary rate limit, 5xx, network, or truncated body."""


class GitHubClient:
    """Wraps httpx with GitHub auth, rate-limit sleeping, and a request odometer."""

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

    def get(self, url: str) -> httpx.Response:
        """GET a URL, sleeping through the primary rate limit; raise on errors."""
        while True:
            try:
                response = self.http.get(url)
            except httpx.TransportError as exc:
                raise TransientHTTPError(f"Network error for {url}: {exc!r}") from exc
            self.requests += 1

            remaining = response.headers.get("X-RateLimit-Remaining")
            if response.status_code in (403, 429) and remaining == "0":
                # Primary limit already exhausted (e.g. another process used the token)
                self._sleep_until_reset(response)
                continue
            if response.status_code in (403, 429) and self._is_secondary_limit(response):
                wait = int(response.headers.get("Retry-After", DEFAULT_RETRY_AFTER))
                self.logger.warning("Secondary rate limit on %s; waiting %ss", url, wait)
                self.sleep(wait)
                raise TransientHTTPError(f"Secondary rate limit ({response.status_code}) on {url}")
            if response.status_code >= 500:
                raise TransientHTTPError(f"GitHub {response.status_code} on {url}")
            if response.status_code >= 400:
                raise RuntimeError(
                    f"GitHub {response.status_code} on {url}: {response.text[:200]}"
                )

            if remaining is not None and int(remaining) <= RATE_LIMIT_BUFFER:
                self._sleep_until_reset(response)
            return response

    @staticmethod
    def _is_secondary_limit(response: httpx.Response) -> bool:
        return (
            response.status_code == 429
            or "Retry-After" in response.headers
            or "secondary rate limit" in response.text.lower()
        )

    def _sleep_until_reset(self, response: httpx.Response) -> None:
        reset = int(response.headers.get("X-RateLimit-Reset", time.time() + 60))
        wait = max(reset - time.time(), 0) + 5  # small cushion for clock skew
        reset_at = datetime.fromtimestamp(reset).strftime("%H:%M:%S")
        self.logger.info(
            "Rate limit: %s requests left, sleeping %dm %02ds until %s",
            response.headers.get("X-RateLimit-Remaining"),
            wait // 60,
            wait % 60,
            reset_at,
        )
        self.sleep(wait)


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

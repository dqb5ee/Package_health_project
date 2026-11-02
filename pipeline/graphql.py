"""GraphQL ingestion of pull requests and their reviews (opt-in extended item).

With PIPELINE_INGESTION=graphql, Task 1 fetches PRs and reviews with GraphQL
instead of REST: one query returns 100 PRs with their reviews, replacing about
100 REST review calls. Commits and releases stay on REST.

Landing files hold the unmodified GraphQL responses, one file per page, in
`pulls_graphql/` (and `reviews_graphql/` for the rare PR with more than 100
reviews). Task 2 translates them into the same REST-shaped records the dbt
staging models read, so nothing downstream changes.
"""

import json
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path

from pipeline.github import API_URL, GRAPHQL_URL, GitHubClient, page_path, read_page, write_page

PAGE_SIZE = 100

REVIEW_FIELDS = "databaseId state submittedAt author { login __typename }"

PULLS_QUERY = f"""
query($owner: String!, $name: String!, $after: String) {{
  rateLimit {{ cost remaining resetAt }}
  repository(owner: $owner, name: $name) {{
    pullRequests(
      first: {PAGE_SIZE}, after: $after, orderBy: {{field: UPDATED_AT, direction: DESC}}
    ) {{
      pageInfo {{ hasNextPage endCursor }}
      nodes {{
        number state createdAt updatedAt closedAt mergedAt
        author {{ login __typename }}
        reviews(first: {PAGE_SIZE}) {{
          pageInfo {{ hasNextPage endCursor }}
          nodes {{ {REVIEW_FIELDS} }}
        }}
      }}
    }}
  }}
}}"""

# Follow-up for a PR whose reviews do not fit in the first 100
REVIEWS_QUERY = f"""
query($owner: String!, $name: String!, $number: Int!, $after: String) {{
  rateLimit {{ cost remaining resetAt }}
  repository(owner: $owner, name: $name) {{
    pullRequest(number: $number) {{
      reviews(first: {PAGE_SIZE}, after: $after) {{
        pageInfo {{ hasNextPage endCursor }}
        nodes {{ {REVIEW_FIELDS} }}
      }}
    }}
  }}
}}"""

PULLS_PATH = ("repository", "pullRequests")
REVIEWS_PATH = ("repository", "pullRequest", "reviews")


def connection(body: dict, path: tuple[str, ...]) -> dict:
    """The paginated connection (pageInfo + nodes) inside a GraphQL response body."""
    node = body["data"]
    for key in path:
        node = node[key]
    return node


def fetch_graphql_pages(
    client: GitHubClient,
    repo: str,
    endpoint: str,
    query: str,
    variables: dict,
    path: tuple[str, ...],
    out_dir: Path,
    prefix: str = "",
    stop: Callable[[list], bool] | None = None,
    first_cursor: str | None = None,
) -> dict:
    """Follow pageInfo.endCursor from page 1, landing one file per response.

    Mirrors fetch_paginated: pages already on disk are reused (with their saved
    cursor), so an interrupted run resumes without requests.
    """
    cursor, page = first_cursor, 1
    summary = {"pages": 0, "records": 0, "fetched": 0, "skipped": 0, "nodes": []}
    while True:
        path_ = page_path(out_dir, page, prefix)
        request_id = (
            f"{GRAPHQL_URL}#{endpoint}:{json.dumps(variables, sort_keys=True)}:after={cursor}"
        )
        landed = read_page(path_, client.logger)
        if landed is not None and landed["url"] != request_id:
            client.logger.warning("Stale page %s (request changed); re-fetching", path_)
            landed = None

        if landed is None:
            body = client.post_graphql(query, {**variables, "after": cursor})
            info = connection(body, path)["pageInfo"]
            landed = {
                "repo": repo,
                "endpoint": endpoint,
                "url": request_id,
                "page": page,
                "fetched_at": datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "next_url": info["endCursor"] if info["hasNextPage"] else None,  # next cursor
                "variables": variables,
                "data": body,
            }
            write_page(path_, landed)
            summary["fetched"] += 1
        else:
            summary["skipped"] += 1

        nodes = connection(landed["data"], path)["nodes"]
        summary["pages"] += 1
        summary["records"] += len(nodes)
        summary["nodes"].extend(nodes)
        if (stop and stop(nodes)) or not landed["next_url"]:
            return summary
        cursor, page = landed["next_url"], page + 1


def fetch_pulls_and_reviews(
    client: GitHubClient, repo: str, repo_dir: Path, pulls_since: datetime
) -> dict[str, dict]:
    """PRs updated since `pulls_since` with all their reviews, via GraphQL."""
    owner, name = repo.split("/")

    def before_cutoff(nodes: list) -> bool:
        return bool(nodes) and datetime.fromisoformat(nodes[-1]["updatedAt"]) < pulls_since

    pulls = fetch_graphql_pages(
        client,
        repo,
        "pulls_graphql",
        PULLS_QUERY,
        {"owner": owner, "name": name},
        PULLS_PATH,
        repo_dir / "pulls_graphql",
        stop=before_cutoff,
    )
    reviews = {"pages": 0, "fetched": 0, "skipped": 0}
    n_reviews = sum(len(pr["reviews"]["nodes"]) for pr in pulls["nodes"])
    for pr in pulls["nodes"]:
        if pr["reviews"]["pageInfo"]["hasNextPage"]:
            more = fetch_graphql_pages(
                client,
                repo,
                "reviews_graphql",
                REVIEWS_QUERY,
                {"owner": owner, "name": name, "number": pr["number"]},
                REVIEWS_PATH,
                repo_dir / "reviews_graphql",
                prefix=f"pr_{pr['number']}_",
                first_cursor=pr["reviews"]["pageInfo"]["endCursor"],
            )
            n_reviews += more["records"]
            for key in reviews:
                reviews[key] += more[key]
    del pulls["nodes"]
    return {"pulls": pulls, "reviews": {**reviews, "records": n_reviews}}


# --- translation to REST-shaped records (used by Tasks 2 and 4) --------------


def rest_user(author: dict | None) -> dict | None:
    """GraphQL author -> REST user. GraphQL drops the "[bot]" suffix REST uses."""
    if author is None:  # deleted account
        return None
    is_bot = author["__typename"] == "Bot"
    login = f"{author['login']}[bot]" if is_bot else author["login"]
    return {"login": login, "type": "Bot" if is_bot else "User"}


def rest_pull(node: dict) -> dict:
    return {
        "number": node["number"],
        "state": "open" if node["state"] == "OPEN" else "closed",  # MERGED is closed in REST
        "created_at": node["createdAt"],
        "updated_at": node["updatedAt"],
        "closed_at": node["closedAt"],
        "merged_at": node["mergedAt"],
        "user": rest_user(node["author"]),
        "source": "graphql",
    }


def rest_review(repo: str, number: int, node: dict) -> dict:
    return {
        "id": node["databaseId"],
        "state": node["state"],
        "submitted_at": node["submittedAt"],
        "user": rest_user(node["author"]),
        "pull_request_url": f"{API_URL}/repos/{repo}/pulls/{number}",
        "source": "graphql",
    }


def graphql_records(raw_dir: Path) -> dict[str, list[dict]]:
    """REST-shaped records from every landed GraphQL page, keyed by REST endpoint.

    Each record carries repo, fetched_at, source_file, and the translated payload.
    """
    records = {"pulls": [], "reviews": []}
    for page_file in sorted(raw_dir.glob("*/pulls_graphql/*.json")):
        landed = json.loads(page_file.read_text())
        meta = {
            "repo": landed["repo"],
            "fetched_at": landed["fetched_at"],
            "source_file": page_file,
        }
        for pr in connection(landed["data"], PULLS_PATH)["nodes"]:
            records["pulls"].append({**meta, "payload": rest_pull(pr)})
            for review in pr["reviews"]["nodes"]:
                payload = rest_review(landed["repo"], pr["number"], review)
                records["reviews"].append({**meta, "payload": payload})
    for page_file in sorted(raw_dir.glob("*/reviews_graphql/*.json")):
        landed = json.loads(page_file.read_text())
        meta = {
            "repo": landed["repo"],
            "fetched_at": landed["fetched_at"],
            "source_file": page_file,
        }
        number = landed["variables"]["number"]
        for review in connection(landed["data"], REVIEWS_PATH)["nodes"]:
            records["reviews"].append(
                {**meta, "payload": rest_review(landed["repo"], number, review)}
            )
    return records

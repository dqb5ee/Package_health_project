"""Task 2 helpers: upsert landed JSON pages into raw_* tables and record load state."""

import logging
from datetime import UTC, datetime
from pathlib import Path

import duckdb

from pipeline.state import LOAD_STATE_TABLE

# folder in data/raw/<repo>/ -> (table, natural key, id type, timestamp used as updated_at)
# Only PRs carry a real updated_at; the others use their closest "when it happened" field.
ENDPOINTS = {
    "commits": ("raw_commits", "sha", "VARCHAR", "$.commit.committer.date"),
    "pulls": ("raw_pull_requests", "number", "BIGINT", "$.updated_at"),
    "reviews": ("raw_pr_reviews", "id", "BIGINT", "$.submitted_at"),
    "releases": ("raw_releases", "id", "BIGINT", "$.published_at"),
}


def create_tables(con: duckdb.DuckDBPyConnection) -> None:
    for table, _, id_type, _ in ENDPOINTS.values():
        con.execute(f"""
            create table if not exists {table} (
                repo        VARCHAR   not null,
                id          {id_type} not null,
                updated_at  TIMESTAMP,          -- UTC
                fetched_at  TIMESTAMP not null, -- UTC, from the landing file
                source_file VARCHAR   not null, -- relative to the project root
                payload     JSON      not null,
                primary key (repo, id)
            )""")
    con.execute(f"""
        create table if not exists {LOAD_STATE_TABLE} (
            repo           VARCHAR   not null,
            endpoint       VARCHAR   not null,
            max_updated_at TIMESTAMP,          -- UTC; Task 1's next watermark
            loaded_at      TIMESTAMP not null, -- UTC
            primary key (repo, endpoint)
        )""")


def upsert_endpoint(
    con: duckdb.DuckDBPyConnection, raw_dir: Path, project_dir: Path, endpoint: str
) -> int:
    """Upsert every record in data/raw/*/<endpoint>/*.json; return records read."""
    table, key, id_type, ts_path = ENDPOINTS[endpoint]
    pattern = f"{raw_dir}/*/{endpoint}/*.json"  # *.json skips half-written *.json.tmp
    if not list(raw_dir.glob(f"*/{endpoint}/*.json")):
        return 0
    # One row per record: unnest each page's `data` list. A record can land twice in
    # one run (a PR updated mid-run moves to an earlier page), and an upsert may not
    # contain the same key twice, so keep only the most recently fetched copy.
    records = f"""
        with pages as (
            select repo, fetched_at, filename, unnest(cast(data as JSON[])) as payload
            from read_json(?, filename = true,
                           columns = {{repo: 'VARCHAR', fetched_at: 'VARCHAR', data: 'JSON'}})
        )
        select repo,
               cast(payload ->> '{key}' as {id_type})   as id,
               cast(payload ->> '{ts_path}' as TIMESTAMP) as updated_at,
               cast(fetched_at as TIMESTAMP)             as fetched_at,
               replace(filename, ?, '')                  as source_file,
               payload
        from pages"""
    params = [pattern, f"{project_dir}/"]
    n_records = con.execute(f"select count(*) from ({records})", params).fetchone()[0]
    con.execute(
        f"""insert or replace into {table}
            select * from ({records})
            qualify row_number() over (
                partition by repo, id order by fetched_at desc, source_file desc) = 1""",
        params,
    )
    return n_records


def update_load_state(con: duckdb.DuckDBPyConnection) -> None:
    """Record the newest updated_at per repo and endpoint for Task 1's next run."""
    loaded_at = datetime.now(UTC).replace(tzinfo=None)  # naive UTC, like every TIMESTAMP here
    for endpoint, (table, *_) in ENDPOINTS.items():
        con.execute(
            f"""insert or replace into {LOAD_STATE_TABLE}
                select repo, ?, max(updated_at), ? from {table} group by repo""",
            [endpoint, loaded_at],
        )


def row_counts(con: duckdb.DuckDBPyConnection) -> dict[str, int]:
    return {
        table: con.execute(f"select count(*) from {table}").fetchone()[0]
        for table, *_ in ENDPOINTS.values()
    }


def load_all(
    db_path: Path,
    raw_dir: Path,
    project_dir: Path,
    logger: logging.Logger | logging.LoggerAdapter,
) -> dict[str, int]:
    """Upsert all endpoints and update load state in one transaction; return row counts.

    If anything fails, the transaction rolls back and the database is unchanged.
    """
    with duckdb.connect(str(db_path)) as con:
        create_tables(con)
        before = row_counts(con)
        con.begin()
        try:
            read = {ep: upsert_endpoint(con, raw_dir, project_dir, ep) for ep in ENDPOINTS}
            update_load_state(con)
            con.commit()
        except Exception:
            con.rollback()
            raise
        after = row_counts(con)

    for endpoint, (table, *_) in ENDPOINTS.items():
        logger.info(
            "%s: %s records in files, rows %s before -> %s after",
            table,
            f"{read[endpoint]:,}",
            f"{before[table]:,}",
            f"{after[table]:,}",
        )
    return after

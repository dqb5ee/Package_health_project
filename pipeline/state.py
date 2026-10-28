"""Load-state watermarks shared by Task 1 (reads them) and Task 2 (writes them)."""

from datetime import UTC, datetime
from pathlib import Path

import duckdb

LOAD_STATE_TABLE = "_load_state"  # columns: repo, endpoint, max_updated_at, loaded_at


def read_watermarks(db_path: Path) -> dict[tuple[str, str], datetime]:
    """Newest loaded `updated_at` per (repo, endpoint); empty before the first load."""
    if not db_path.exists():
        return {}
    with duckdb.connect(str(db_path), read_only=True) as con:
        exists = con.execute(
            "select count(*) from information_schema.tables where table_name = ?",
            [LOAD_STATE_TABLE],
        ).fetchone()[0]
        if not exists:
            return {}
        rows = con.execute(
            f"select repo, endpoint, max_updated_at from {LOAD_STATE_TABLE}"
        ).fetchall()
    # max_updated_at is a naive TIMESTAMP holding UTC, so attach the zone back
    return {
        (repo, endpoint): ts.replace(tzinfo=UTC) for repo, endpoint, ts in rows if ts
    }

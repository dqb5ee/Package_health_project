"""Tests for Task 6: plots render from the marts and colors stay fixed per repo."""

import duckdb
import pandas as pd

from main import DEFAULT_REPOS
from pipeline.plots import REPO_COLORS, make_plots
from pipeline.scoring import DIMENSIONS

REPOS = DEFAULT_REPOS.split(",")


def test_every_configured_repo_has_its_own_color():
    assert set(REPO_COLORS) == set(REPOS)
    assert len(set(REPO_COLORS.values())) == len(REPOS)


def test_make_plots_writes_three_pngs(tmp_path):
    con = duckdb.connect()
    ranking = pd.DataFrame(
        {"rank": [1, 2, 3], "repo": REPOS, "health_score": [0.8, 0.5, 0.2]}
        | {dim: [1.0, 0.5, 0.0] for dim in DIMENSIONS}
    )
    months = pd.date_range("2024-01-01", periods=4, freq="MS")
    monthly = pd.DataFrame(
        [
            {
                "repo": repo,
                "month": month.date(),
                "commits": 10 + i,
                "prs_opened": 5,
                "prs_merged": 4,
                "prs_closed_unmerged": 1,
                "merge_ratio": 0.8,
                "active_contributors": 3 + i,
                "median_first_review_hours": 12.0 + i,
                "median_merge_hours": 30.0,
                "is_partial_month": i == len(months) - 1,
            }
            for repo in REPOS
            for i, month in enumerate(months)
        ]
    )
    inputs = pd.DataFrame(
        {
            "repo": REPOS,
            "median_hours_to_first_review": [10.0, 20.0, 30.0],
            "merge_rate": [0.9, 0.7, 0.5],
        }
    )
    for name, frame in [
        ("health_ranking", ranking),
        ("mart_repo_monthly", monthly),
        ("mart_health_inputs", inputs),
    ]:
        con.register("frame", frame)
        con.execute(f"create table {name} as select * from frame")
        con.unregister("frame")

    paths = make_plots(con, tmp_path)

    assert [p.name for p in paths] == [
        "1_dimension_profile.png",
        "2_monthly_trends.png",
        "3_review_vs_merge.png",
    ]
    assert all(p.stat().st_size > 10_000 for p in paths)

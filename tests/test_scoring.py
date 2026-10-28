"""Tests for Task 5's standardization, weighting, and ranking."""

import logging

import duckdb
import pandas as pd
import pytest

from pipeline.scoring import (
    DIMENSIONS,
    WEIGHTS,
    Metric,
    rank_sum_weights,
    run_scoring,
    score_repos,
    standardize,
    usable_dimensions,
)

LOGGER = logging.getLogger("test")


def test_rank_sum_weights_follow_order_and_sum_to_one():
    weights = rank_sum_weights(["a", "b", "c"])
    assert weights == pytest.approx({"a": 3 / 6, "b": 2 / 6, "c": 1 / 6})
    assert sum(WEIGHTS.values()) == pytest.approx(1)
    assert list(WEIGHTS) == list(DIMENSIONS)  # first dimension gets the most weight
    assert WEIGHTS["responsiveness"] > WEIGHTS["throughput"]


def test_minmax_puts_best_at_one_and_keeps_proportions():
    scaled = standardize(pd.Series({"a": 10.0, "b": 12.0, "c": 20.0}))
    assert scaled.to_dict() == pytest.approx({"a": 0.0, "b": 0.2, "c": 1.0})


def test_lower_is_better_metric_is_flipped():
    inputs = pd.DataFrame({"hours": [5.0, 50.0]}, index=["fast", "slow"])
    dims = {"speed": [Metric("hours", -1, "")]}
    _, subscores, _ = score_repos(inputs, {"speed": 1.0}, dimensions=dims)
    assert subscores["speed"].to_dict() == {"fast": 1.0, "slow": 0.0}


def test_tied_metric_is_neutral():
    assert standardize(pd.Series({"a": 3.0, "b": 3.0})).tolist() == [0.5, 0.5]


def test_score_is_weighted_mean_of_subscores():
    inputs = pd.DataFrame({"x": [1.0, 0.0], "y": [0.0, 1.0]}, index=["r1", "r2"])
    dims = {"dx": [Metric("x", 1, "")], "dy": [Metric("y", 1, "")]}
    _, _, total = score_repos(inputs, {"dx": 3.0, "dy": 1.0}, dimensions=dims)
    assert total.to_dict() == pytest.approx({"r1": 0.75, "r2": 0.25})


def test_run_scoring_writes_ranked_table(tmp_path):
    columns = [m.column for metrics in DIMENSIONS.values() for m in metrics]
    # "good" is best on every metric: 1 where higher is healthier, 0 where lower is
    good = {m.column: float(m.direction > 0) for metrics in DIMENSIONS.values() for m in metrics}
    bad = {c: 1.0 - v for c, v in good.items()}
    con = duckdb.connect(str(tmp_path / "db.duckdb"))
    frame = pd.DataFrame([{"repo": "good/repo", **good}, {"repo": "bad/repo", **bad}])
    con.register("inputs", frame[["repo", *columns]])
    con.execute("create table mart_health_inputs as select * from inputs")
    con.execute(
        "create table fct_pull_requests (repo varchar, author_login varchar,"
        " is_merged boolean, is_bot boolean)"
    )

    run_scoring(con, LOGGER)

    rows = con.execute(
        "select rank, repo, health_score from health_ranking order by rank"
    ).fetchall()
    assert [(rank, repo) for rank, repo, _ in rows] == [(1, "good/repo"), (2, "bad/repo")]
    assert [score for *_, score in rows] == pytest.approx([1.0, 0.0])
    n_scores = con.execute("select count(*) from health_metric_scores").fetchone()[0]
    assert n_scores == 2 * len(columns)


def test_metric_missing_for_a_repo_is_left_out_not_fatal():
    inputs = pd.DataFrame(
        {m.column: [1.0, 2.0] for metrics in DIMENSIONS.values() for m in metrics},
        index=["r1", "r2"],
    )
    inputs.loc["r2", "commit_trend_pct"] = float("nan")  # e.g. under two complete months
    dimensions, dropped = usable_dimensions(inputs)
    assert dropped == ["commit_trend_pct"]
    assert "activity" not in dimensions  # its only metric is gone
    assert len(dimensions) == len(DIMENSIONS) - 1

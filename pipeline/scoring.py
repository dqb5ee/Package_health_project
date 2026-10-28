"""Task 5: composite health score and ranking from mart_health_inputs.

Method: each metric is min-max scaled across the repos (after flipping metrics
where lower is healthier), so 1 = best and 0 = worst. A dimension's subscore is
the mean of its metrics, and the health score is the weighted sum of subscores.
"""

import logging
from typing import NamedTuple

import duckdb
import pandas as pd

Logger = logging.Logger | logging.LoggerAdapter


class Metric(NamedTuple):
    column: str  # column in mart_health_inputs
    direction: int  # +1: higher is healthier, -1: lower is healthier
    definition: str


# Dimensions in the priority order of ASSESSING-HEALTH.md (its list is ordered by
# importance: it ranks raw volume metrics last). Weights are derived from this order.
# Every metric is a rate, share, median, or slope, so size alone does not win;
# commits_per_week and active_contributors_per_quarter are left out as volume.
DIMENSIONS: dict[str, list[Metric]] = {
    "responsiveness": [
        Metric(
            "median_hours_to_first_review",
            -1,
            "Median hours from PR creation to the first review not by the author or a bot",
        ),
        Metric(
            "pct_reviewed_within_7d",
            +1,
            "Share of PRs (opened 7+ days before run time) reviewed within 7 days",
        ),
        Metric(
            "pct_merged_with_approval",
            +1,
            "Share of merged PRs with an approving non-author, non-bot review",
        ),
    ],
    "contributor_base": [
        Metric(
            "top_author_share",
            -1,
            "Share of merged PRs written by the most prolific non-bot author",
        ),
    ],
    "activity": [
        Metric(
            "commit_trend_pct",
            +1,
            "Trend: slope of monthly commits over complete months / average monthly commits",
        ),
    ],
    "release_cadence": [
        Metric("releases_per_year", +1, "Published releases per year of the window"),
        Metric(
            "release_gap_cv",
            -1,
            "Regularity: coefficient of variation of days between releases",
        ),
    ],
    "backlog": [
        Metric("pct_open_stale", -1, "Share of open PRs with no activity in 180+ days"),
    ],
    "throughput": [
        Metric("merge_rate", +1, "Merged / (merged + closed unmerged) PRs"),
        Metric("median_hours_to_merge", -1, "Median hours from PR creation to merge"),
    ],
}


def rank_sum_weights(dimensions: list[str]) -> dict[str, float]:
    """Rank-sum weights: rank k of n gets (n - k + 1) / (n(n+1)/2)."""
    n = len(dimensions)
    total = n * (n + 1) / 2
    return {dim: (n - k) / total for k, dim in enumerate(dimensions)}


WEIGHTS = rank_sum_weights(list(DIMENSIONS))


def standardize(x: pd.Series, method: str = "minmax") -> pd.Series:
    """Scale one direction-adjusted metric across repos; higher is always healthier.

    minmax: best = 1, worst = 0, the rest placed proportionally (the scoring method).
    zscore and rank are used only in the sensitivity check. A metric on which every
    repo ties carries no information and scores 0.5 (minmax/rank) or 0 (zscore).
    """
    if method == "minmax":
        spread = x.max() - x.min()
        return (x - x.min()) / spread if spread else pd.Series(0.5, index=x.index)
    if method == "zscore":
        sd = x.std()
        return (x - x.mean()) / sd if sd else pd.Series(0.0, index=x.index)
    if method == "rank":
        return (x.rank() - 1) / (len(x) - 1) if len(x) > 1 else pd.Series(0.5, index=x.index)
    raise ValueError(f"unknown method {method!r}")


def score_repos(
    inputs: pd.DataFrame,
    weights: dict[str, float] = WEIGHTS,
    method: str = "minmax",
    dimensions: dict[str, list[Metric]] = DIMENSIONS,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.Series]:
    """Return (metric scores, dimension subscores, health score), indexed by repo."""
    metric_scores = pd.DataFrame(
        {
            m.column: standardize(inputs[m.column] * m.direction, method)
            for metrics in dimensions.values()
            for m in metrics
        }
    )
    subscores = pd.DataFrame(
        {
            dim: metric_scores[[m.column for m in metrics]].mean(axis=1)
            for dim, metrics in dimensions.items()
            if dim in weights
        }
    )
    total = sum(subscores[dim] * w for dim, w in weights.items()) / sum(weights.values())
    return metric_scores, subscores, total


def ranking_table(subscores: pd.DataFrame, total: pd.Series) -> pd.DataFrame:
    """Repos ordered healthiest first, with rank, score, and every subscore."""
    table = subscores.assign(health_score=total).sort_values("health_score", ascending=False)
    table.insert(0, "rank", range(1, len(table) + 1))
    return table.reset_index(names="repo")[["rank", "repo", "health_score", *subscores.columns]]


def sensitivity(
    inputs: pd.DataFrame, dimensions: dict[str, list[Metric]], weights: dict[str, float]
) -> pd.DataFrame:
    """Ranking order under alternative standardizations, weights, and dropped dimensions."""
    scenarios = {
        "chosen: min-max, rank-sum weights": ("minmax", weights),
        "z-score, rank-sum weights": ("zscore", weights),
        "rank, rank-sum weights": ("rank", weights),
        "min-max, equal weights": ("minmax", dict.fromkeys(dimensions, 1.0)),
    }
    if len(dimensions) > 1:
        for dim in dimensions:
            scenarios[f"min-max, without {dim}"] = (
                "minmax",
                {d: w for d, w in weights.items() if d != dim},
            )
    rows = []
    for name, (method, scenario_weights) in scenarios.items():
        total = score_repos(inputs, scenario_weights, method, dimensions)[2]
        total = total.sort_values(ascending=False)
        rows.append({"scenario": name, "order (healthiest first)": " > ".join(total.index)})
    return pd.DataFrame(rows)


def metric_table(
    inputs: pd.DataFrame, metric_scores: pd.DataFrame, dimensions: dict[str, list[Metric]]
) -> pd.DataFrame:
    """Long table: one row per repo x metric with its value and min-max score."""
    rows = [
        {
            "repo": repo,
            "dimension": dim,
            "metric": m.column,
            "healthier_if": "higher" if m.direction > 0 else "lower",
            "value": float(inputs.at[repo, m.column]),
            "score": float(metric_scores.at[repo, m.column]),
        }
        for dim, metrics in dimensions.items()
        for m in metrics
        for repo in inputs.index
    ]
    return pd.DataFrame(rows)


def usable_dimensions(inputs: pd.DataFrame) -> tuple[dict[str, list[Metric]], list[str]]:
    """Dimensions restricted to metrics known for every repo, plus the metrics dropped.

    A metric that is NULL for some repo (e.g. a trend slope with under two complete
    months) cannot be compared fairly, so it is left out; a dimension left with no
    metrics is left out too, and the remaining weights are renormalized.
    """
    dimensions, dropped = {}, []
    for dim, metrics in DIMENSIONS.items():
        known = [m for m in metrics if not inputs[m.column].isna().any()]
        dropped += [m.column for m in metrics if m not in known]
        if known:
            dimensions[dim] = known
    return dimensions, dropped


def bus_factor(con: duckdb.DuckDBPyConnection) -> pd.DataFrame:
    """Fewest non-bot authors who together wrote 50% of each repo's merged PRs."""
    sql = """
        with author_merges as (
            select repo, author_login, count(*) as merged
            from fct_pull_requests where is_merged and not is_bot group by all
        ),
        cumulative as (
            select repo,
                   row_number() over (partition by repo order by merged desc, author_login) as k,
                   sum(merged) over (partition by repo order by merged desc, author_login
                                     rows between unbounded preceding and current row) as cum,
                   sum(merged) over (partition by repo) as total
            from author_merges
        )
        select repo, cast(min(k) as integer) as bus_factor
        from cumulative where cum >= 0.5 * total group by repo order by repo"""
    return pd.DataFrame(con.execute(sql).fetchnumpy())


def run_scoring(con: duckdb.DuckDBPyConnection, logger: Logger) -> pd.DataFrame:
    """Score and rank the repos; log everything and write health_ranking and
    health_metric_scores back to the database."""
    inputs = pd.DataFrame(con.execute("select * from mart_health_inputs").fetchnumpy())
    inputs = inputs.set_index("repo").sort_index()
    dimensions, dropped = usable_dimensions(inputs)
    for metric in dropped:
        logger.warning(
            "WARNING: %s is NULL for at least one repo (e.g. too few complete months or"
            " releases in the window), so it is left out of the comparison",
            metric,
        )
    if not dimensions:
        raise ValueError("No metric in mart_health_inputs is available for every repo")
    weights = {dim: WEIGHTS[dim] for dim in dimensions}  # score_repos renormalizes
    total_weight = sum(weights.values())
    columns = [m.column for metrics in dimensions.values() for m in metrics]

    definitions = pd.DataFrame(
        [
            {
                "dimension": dim,
                "weight": f"{weights[dim] / total_weight:.1%}",
                "metric": m.column,
                "healthier_if": "higher" if m.direction > 0 else "lower",
                "definition": m.definition,
            }
            for dim, metrics in dimensions.items()
            for m in metrics
        ]
    )
    logger.info(
        "Metrics and weights (rank-sum weights from the dimension order of ASSESSING-HEALTH.md):"
        "\n%s",
        definitions.to_string(index=False),
    )

    values = inputs[columns].T
    values["spread_vs_mean"] = [
        f"{(row.max() - row.min()) / abs(row.mean()):.0%}"
        for _, row in inputs[columns].T.iterrows()
    ]
    logger.info(
        "Raw metric values (spread_vs_mean = range / |mean|; min-max stretches every"
        " metric to 0-1, so small spreads are magnified):\n%s",
        values.to_string(float_format=lambda v: f"{v:.4g}"),
    )

    metric_scores, subscores, total = score_repos(inputs, weights, "minmax", dimensions)
    logger.info(
        "Min-max metric scores (1 = best of the three, 0 = worst):\n%s",
        metric_scores.T.to_string(float_format=lambda v: f"{v:.2f}"),
    )

    ranking = ranking_table(subscores, total)
    logger.info(
        "Health ranking (score and subscores on 0-1):\n%s",
        ranking.to_string(index=False, float_format=lambda v: f"{v:.3f}"),
    )
    logger.info(
        "Sensitivity of the ranking:\n%s",
        sensitivity(inputs, dimensions, weights).to_string(index=False),
    )
    logger.info(
        "Context, not scored: bus factor (fewest non-bot authors making up 50%% of merged PRs)."
        " It is a raw count, so the score uses top_author_share, which orders repos the same"
        " way:\n%s",
        bus_factor(con).to_string(index=False),
    )

    scores = metric_table(inputs, metric_scores, dimensions)
    con.register("ranking_df", ranking)
    con.register("scores_df", scores)
    con.execute("create or replace table health_ranking as select * from ranking_df")
    con.execute("create or replace table health_metric_scores as select * from scores_df")
    con.unregister("ranking_df")
    con.unregister("scores_df")
    logger.info(
        "Wrote health_ranking (%s rows) and health_metric_scores (%s rows)",
        len(ranking),
        len(scores),
    )
    return ranking

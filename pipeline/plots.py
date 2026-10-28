"""Task 6 helpers: the three multi-dimensional PNG plots, read from DuckDB.

Every plot uses the same color per repo (REPO_COLORS), validated for color-vision
deficiency as a 3-color palette. Text is always ink, never a series color, and
every chart has a legend so identity never rests on color alone.
"""

from pathlib import Path

import duckdb
import matplotlib

matplotlib.use("Agg")  # render to files; no display needed

import matplotlib.dates as mdates  # noqa: E402
import matplotlib.patheffects as patheffects  # noqa: E402
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402
from matplotlib.lines import Line2D  # noqa: E402
from matplotlib.ticker import FuncFormatter, PercentFormatter  # noqa: E402

from pipeline.scoring import DIMENSIONS, WEIGHTS  # noqa: E402

# Fixed per repo (identity, never rank), from the first three categorical slots
REPO_COLORS = {
    "scikit-learn/scikit-learn": "#2a78d6",  # blue
    "dask/dask": "#eb6834",  # orange
    "plotly/plotly.py": "#1baf7a",  # aqua
}

SURFACE = "#fcfcfb"
INK = "#0b0b0b"
INK_SECONDARY = "#52514e"
INK_MUTED = "#898781"
GRID = "#e1e0d9"
BASELINE = "#c3c2b7"

STYLE = {
    "figure.facecolor": SURFACE,
    "axes.facecolor": SURFACE,
    "savefig.facecolor": SURFACE,
    "font.size": 10,
    "text.color": INK,
    "axes.titlesize": 11,
    "axes.titleweight": "bold",
    "axes.titlecolor": INK,
    "axes.labelcolor": INK_SECONDARY,
    "axes.labelsize": 9.5,
    "axes.edgecolor": BASELINE,
    "axes.linewidth": 0.8,
    "axes.spines.top": False,
    "axes.spines.right": False,
    "axes.grid": True,
    "axes.axisbelow": True,
    "grid.color": GRID,
    "grid.linewidth": 0.8,
    "grid.linestyle": "-",
    "xtick.color": INK_MUTED,
    "ytick.color": INK_MUTED,
    "xtick.labelcolor": INK_SECONDARY,
    "ytick.labelcolor": INK_SECONDARY,
    "xtick.labelsize": 8.5,
    "ytick.labelsize": 8.5,
    "legend.frameon": False,
    "legend.fontsize": 9.5,
    "lines.linewidth": 2,
    "lines.solid_capstyle": "round",
    "lines.solid_joinstyle": "round",
}

DIMENSION_LABELS = {
    "responsiveness": "Responsiveness",
    "contributor_base": "Contributor base",
    "activity": "Activity trend",
    "release_cadence": "Release cadence",
    "backlog": "Backlog",
    "throughput": "Throughput",
}


def short(repo: str) -> str:
    return repo.split("/")[1]


def query_df(con: duckdb.DuckDBPyConnection, sql: str) -> pd.DataFrame:
    return pd.DataFrame(con.execute(sql).fetchnumpy())


def ranked_repos(con: duckdb.DuckDBPyConnection) -> pd.DataFrame:
    return query_df(con, "select rank, repo, health_score from health_ranking order by rank")


def repo_legend(ranking: pd.DataFrame, marker: str = "line") -> list[Line2D]:
    """Legend handles in rank order, labeled with rank and score."""
    handles = []
    for row in ranking.itertuples():
        label = f"#{row.rank} {short(row.repo)} ({row.health_score:.3f})"
        if marker == "line":
            handle = Line2D([], [], color=REPO_COLORS[row.repo], lw=2, label=label)
        else:
            handle = Line2D(
                [],
                [],
                ls="",
                marker="o",
                ms=9,
                mfc=REPO_COLORS[row.repo],
                mec=SURFACE,
                label=label,
            )
        handles.append(handle)
    return handles


def add_titles(fig: plt.Figure, title: str, subtitle: str) -> None:
    """Title and subtitle stacked just above the axes (call after tight_layout)."""
    fig.text(0.01, 1.0, subtitle, ha="left", va="bottom", fontsize=9.5, color=INK_SECONDARY)
    fig.text(0.01, 1.035, title, ha="left", va="bottom", fontsize=14, fontweight="bold")


def save(fig: plt.Figure, path: Path) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(path, dpi=150, bbox_inches="tight")
    plt.close(fig)
    return path


# --- 1. dimension profile ----------------------------------------------------


def dimension_profile(con: duckdb.DuckDBPyConnection, path: Path) -> Path:
    """One bar panel per repo in rank order: the six dimension subscores."""
    ranking = query_df(con, "select * from health_ranking order by rank")
    # Weight order, heaviest first; only dimensions that were scored this run
    dims = [d for d in DIMENSIONS if d in ranking.columns]
    total_weight = sum(WEIGHTS[d] for d in dims)
    labels = [f"{DIMENSION_LABELS[d]} ({WEIGHTS[d] / total_weight:.0%})" for d in dims]

    with plt.rc_context(STYLE):
        fig, axes = plt.subplots(1, len(ranking), figsize=(13, 4.6), sharey=True)
        for ax, row in zip(axes, ranking.itertuples(), strict=True):
            values = [getattr(row, d) for d in dims]
            y = range(len(dims))
            ax.barh(y, values, height=0.55, color=REPO_COLORS[row.repo])
            for yi, v in zip(y, values, strict=True):
                ax.text(v + 0.02, yi, f"{v:.2f}", va="center", fontsize=8.5, color=INK_SECONDARY)
            ax.set_xlim(0, 1.15)
            ax.set_xticks([0, 0.5, 1])
            ax.set_yticks(list(y), labels)
            ax.invert_yaxis()  # heaviest weight at the top
            ax.grid(axis="y", visible=False)
            ax.tick_params(axis="y", length=0)
            ax.set_title(
                f"#{row.rank} {short(row.repo)}   score {row.health_score:.3f}", loc="left"
            )
            ax.set_xlabel("Subscore (0 = worst, 1 = best of the 3)")
        axes[0].set_ylabel("Health dimension (weight in score)")
        fig.legend(
            handles=repo_legend(ranking, marker="dot"),
            loc="lower center",
            ncol=3,
            bbox_to_anchor=(0.5, -0.06),
        )
        fig.tight_layout()
        add_titles(
            fig,
            "Health dimension profiles, ranked healthiest to least healthy",
            "Each subscore averages its min-max-scaled metrics; the score weights them "
            "(weights in parentheses, rank-sum from ASSESSING-HEALTH.md).",
        )
        return save(fig, path)


# --- 2. monthly trends -------------------------------------------------------

TREND_PANELS = [  # (column, title, y-axis label, scale)
    ("commits", "Commits", "commits per month", "linear"),
    ("prs_opened", "PRs opened", "PRs per month", "linear"),
    ("prs_merged", "PRs merged", "PRs per month", "linear"),
    ("prs_closed_unmerged", "PRs closed without merging", "PRs per month", "linear"),
    ("merge_ratio", "Merge ratio", "merged / (merged + closed unmerged)", "share"),
    ("active_contributors", "Active contributors", "distinct non-bot PR authors", "linear"),
    ("median_first_review_hours", "Median time to first review", "hours (log scale)", "log"),
    ("median_merge_hours", "Median time to merge", "hours (log scale)", "log"),
]


def monthly_trends(con: duckdb.DuckDBPyConnection, path: Path) -> Path:
    """Small multiples from mart_repo_monthly: one panel per metric, one line per repo."""
    monthly = query_df(con, "select * from mart_repo_monthly order by repo, month")
    monthly["month"] = pd.to_datetime(monthly["month"])
    ranking = ranked_repos(con)

    with plt.rc_context(STYLE):
        fig, axes = plt.subplots(2, 4, figsize=(17, 8), sharex=True)
        for ax, (col, title, ylabel, scale) in zip(axes.flat, TREND_PANELS, strict=True):
            for repo in ranking["repo"]:
                rows = monthly[monthly["repo"] == repo]
                done, partial = rows[~rows["is_partial_month"]], rows[rows["is_partial_month"]]
                color = REPO_COLORS[repo]
                ax.plot(done["month"], done[col], color=color)
                # The run month is incomplete: a hollow marker, not joined to the line
                ax.plot(
                    partial["month"],
                    partial[col],
                    ls="",
                    marker="o",
                    ms=7,
                    mfc=SURFACE,
                    mec=color,
                    mew=2,
                )
            ax.set_title(title, loc="left")
            ax.set_ylabel(ylabel)
            if ax in axes[-1]:  # bottom row; the top row shares these x-axes
                ax.set_xlabel("Month")
            if scale == "log":
                ax.set_yscale("log")
                ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:g}"))
            elif scale == "share":
                ax.set_ylim(0, 1.02)
                ax.yaxis.set_major_formatter(PercentFormatter(1.0))
            else:
                ax.set_ylim(bottom=0)
            ax.xaxis.set_major_locator(mdates.MonthLocator(bymonth=[1, 7]))
            ax.xaxis.set_major_formatter(mdates.DateFormatter("%b\n%Y"))
        first, last = monthly["month"].min(), monthly["month"].max()
        fig.legend(
            handles=repo_legend(ranking),
            loc="upper right",
            ncol=3,
            bbox_to_anchor=(0.995, 1.0),
        )
        fig.tight_layout(rect=(0, 0, 1, 0.96))
        add_titles(
            fig,
            f"Monthly activity by repo, {first:%B %Y} to {last:%B %Y}",
            f"From mart_repo_monthly. Hollow markers are {last:%B %Y}, a partial month. "
            "Gaps in the hour panels are months with no reviewed or merged PRs.",
        )
        return save(fig, path)


# --- 3. relationship ---------------------------------------------------------


def contributor_size(n: pd.Series | float) -> pd.Series | float:
    """Marker area in points^2 for a count of active contributors."""
    return 12 + n * 4


def review_vs_merge(con: duckdb.DuckDBPyConnection, path: Path) -> Path:
    """Bubble chart, one dot per repo-month: review speed vs. merge ratio, sized by
    active contributors, colored by repo; each repo's window-wide value is labeled."""
    months = query_df(
        con,
        """select repo, median_first_review_hours, merge_ratio, active_contributors
           from mart_repo_monthly
           where not is_partial_month
             and median_first_review_hours is not null and merge_ratio is not null""",
    )
    overall = query_df(
        con, "select repo, median_hours_to_first_review, merge_rate from mart_health_inputs"
    )
    ranking = ranked_repos(con)

    with plt.rc_context(STYLE):
        fig, ax = plt.subplots(figsize=(12, 6.5))
        for repo in ranking["repo"]:
            rows = months[months["repo"] == repo]
            ax.scatter(
                rows["median_first_review_hours"],
                rows["merge_ratio"],
                s=contributor_size(rows["active_contributors"]),
                color=REPO_COLORS[repo],
                alpha=0.55,
                edgecolors=SURFACE,
                linewidths=1.5,
                zorder=2,
            )
        for row in overall.itertuples():
            ax.scatter(
                row.median_hours_to_first_review,
                row.merge_rate,
                marker="D",
                s=110,
                color=REPO_COLORS[row.repo],
                edgecolors=INK,
                linewidths=1.2,
                zorder=3,
            )
            ax.annotate(
                f"{short(row.repo)} overall",
                (row.median_hours_to_first_review, row.merge_rate),
                xytext=(9, -3),
                textcoords="offset points",
                fontsize=9,
                color=INK,
                fontweight="bold",
                zorder=4,
                path_effects=[patheffects.withStroke(linewidth=3, foreground=SURFACE)],
            )
        ax.set_xscale("log")
        ax.xaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:g}"))
        ax.yaxis.set_major_formatter(PercentFormatter(1.0))
        ax.set_ylim(0, 1.03)
        ax.set_xlabel("Median hours to first review that month (log scale; left is faster)")
        ax.set_ylabel("Merge ratio that month: merged / (merged + closed unmerged)")
        ax.set_title(
            "Review speed vs. merge ratio, one dot per repo-month (complete months)",
            loc="left",
            fontsize=13,
            pad=26,
        )
        ax.text(
            0,
            1.025,
            "Dot size = active contributors that month. Diamonds = each repo's whole-window "
            "median review time and merge rate.",
            transform=ax.transAxes,
            fontsize=9.5,
            color=INK_SECONDARY,
        )
        sizes = [
            Line2D(
                [],
                [],
                ls="",
                marker="o",
                ms=contributor_size(n) ** 0.5,
                mfc=INK_MUTED,
                mec=SURFACE,
                alpha=0.6,
                label=f"{n} contributors",
            )
            for n in (10, 50, 100)
        ]
        diamond = Line2D(
            [], [], ls="", marker="D", ms=8, mfc=SURFACE, mec=INK, label="whole-window value"
        )
        legend = ax.legend(
            handles=repo_legend(ranking, marker="dot"),
            loc="upper left",
            bbox_to_anchor=(1.02, 1.0),
            title="Repo (rank, score)",
            alignment="left",
        )
        ax.add_artist(legend)
        ax.legend(
            handles=[*sizes, diamond],
            loc="upper left",
            bbox_to_anchor=(1.02, 0.7),
            labelspacing=1.4,
            borderpad=0.6,
            title="Encoding",
            alignment="left",
        )
        fig.tight_layout()
        return save(fig, path)


def make_plots(con: duckdb.DuckDBPyConnection, plots_dir: Path) -> list[Path]:
    return [
        dimension_profile(con, plots_dir / "1_dimension_profile.png"),
        monthly_trends(con, plots_dir / "2_monthly_trends.png"),
        review_vs_merge(con, plots_dir / "3_review_vs_merge.png"),
    ]

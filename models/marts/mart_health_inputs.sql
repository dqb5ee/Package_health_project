-- One row per repo: every candidate health metric for Task 5. Each column is a
-- rate, share, median, or slope, never a raw count, so size alone does not win.
with run as (
    select
        {{ run_time() }}                                                  as run_time,
        date_diff('second', {{ window_start() }}, {{ run_time() }}) / 86400.0 as window_days
),

repos as (select distinct repo from {{ ref('mart_repo_monthly') }}),

prs as (select * from {{ ref('fct_pull_requests') }}),

pr_metrics as (
    select
        prs.repo,
        median(hours_to_first_review)                                          as median_hours_to_first_review,
        -- only PRs old enough to have had 7 days for a review
        avg(reviewed_within_7d::int) filter (where created_at <= run.run_time - interval 7 days)
                                                                               as pct_reviewed_within_7d,
        avg(has_approving_review::int) filter (where is_merged)                as pct_merged_with_approval,
        sum(is_merged::int) / nullif(sum((is_merged or is_closed_unmerged)::int), 0) as merge_rate,
        median(hours_to_merge)                                                 as median_hours_to_merge,
        avg(is_stale::int) filter (where is_open)                              as pct_open_stale
    from prs
    cross join run
    group by prs.repo
),

commit_metrics as (
    select
        repo,
        sum(commits) / (any_value(run.window_days) / 7)                        as commits_per_week,
        regr_slope(commits, month_index) filter (where not is_partial_month)   as commit_trend,
        -- slope as a share of the repo's average month, comparable across sizes
        regr_slope(commits, month_index) filter (where not is_partial_month)
            / nullif(avg(commits) filter (where not is_partial_month), 0)      as commit_trend_pct
    from {{ ref('mart_repo_monthly') }}
    cross join run
    group by repo
),

release_metrics as (
    select
        repo,
        count(*)                                                as n_releases,
        stddev_samp(days_since_previous) / nullif(avg(days_since_previous), 0) as release_gap_cv
    from {{ ref('fct_releases') }}
    group by repo
),

quarterly_authors as (
    select repo, date_trunc('quarter', created_at) as quarter, count(distinct author_login) as authors
    from prs
    cross join run
    where not is_bot
      and date_trunc('quarter', created_at) < date_trunc('quarter', run.run_time)  -- complete quarters
    group by all
),

-- Bus factor: fewest authors who together account for 50% of merged PRs
author_merges as (
    select repo, author_login, count(*) as merged
    from prs
    where is_merged and not is_bot
    group by all
),

cumulative as (
    select
        repo,
        row_number() over (partition by repo order by merged desc, author_login)  as k,
        sum(merged) over (partition by repo order by merged desc, author_login
                          rows between unbounded preceding and current row)       as cum_merged,
        sum(merged) over (partition by repo)                                       as total_merged
    from author_merges
)

select
    r.repo,
    c.commits_per_week,
    c.commit_trend,
    c.commit_trend_pct,
    p.median_hours_to_first_review,
    p.pct_reviewed_within_7d,
    p.pct_merged_with_approval,
    p.merge_rate,
    p.median_hours_to_merge,
    p.pct_open_stale,
    coalesce(rel.n_releases, 0) / (run.window_days / 365.25)   as releases_per_year,
    rel.release_gap_cv,
    q.active_contributors_per_quarter,
    b.bus_factor
from repos as r
cross join run
left join commit_metrics as c   on c.repo = r.repo
left join pr_metrics as p       on p.repo = r.repo
left join release_metrics as rel on rel.repo = r.repo
left join (
    select repo, avg(authors) as active_contributors_per_quarter from quarterly_authors group by repo
) as q on q.repo = r.repo
left join (
    select repo, min(k) as bus_factor from cumulative where cum_merged >= 0.5 * total_merged group by repo
) as b on b.repo = r.repo

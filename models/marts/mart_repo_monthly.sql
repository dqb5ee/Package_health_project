-- One row per repo x month, January 2024 through the run month. Months come from
-- a date spine, so a month with no activity shows 0 instead of disappearing.
-- Each event counts in the month it happened (opened / merged / closed).
with months as (
    select cast(month as date) as month
    from generate_series(
        date_trunc('month', {{ window_start() }}),
        date_trunc('month', {{ run_time() }}),
        interval 1 month
    ) as t(month)
),

repos as (
    select distinct repo from {{ ref('stg_pull_requests') }}
    union
    select distinct repo from {{ ref('stg_commits') }}
),

prs as (select * from {{ ref('fct_pull_requests') }}),

opened as (
    select
        repo,
        cast(date_trunc('month', created_at) as date)              as month,
        count(*)                                                    as prs_opened,
        median(hours_to_first_review)                              as median_first_review_hours,
        count(distinct author_login) filter (where not is_bot)      as active_contributors
    from prs
    group by all
),

merged as (
    select
        repo,
        cast(date_trunc('month', merged_at) as date) as month,
        count(*)                                      as prs_merged,
        median(hours_to_merge)                        as median_merge_hours
    from prs
    where is_merged
    group by all
),

closed_unmerged as (
    select repo, cast(date_trunc('month', closed_at) as date) as month, count(*) as prs_closed_unmerged
    from prs
    where is_closed_unmerged
    group by all
),

commits as (
    select repo, cast(date_trunc('month', committed_at) as date) as month, count(*) as commits
    from {{ ref('stg_commits') }}
    group by all
)

select
    r.repo,
    m.month,
    r.repo || '|' || strftime(m.month, '%Y-%m')                     as repo_month,
    date_diff('month', date_trunc('month', {{ window_start() }}), m.month) as month_index,
    coalesce(o.prs_opened, 0)                                         as prs_opened,
    coalesce(mg.prs_merged, 0)                                        as prs_merged,
    coalesce(c.prs_closed_unmerged, 0)                                as prs_closed_unmerged,
    coalesce(mg.prs_merged, 0)
        / nullif(coalesce(mg.prs_merged, 0) + coalesce(c.prs_closed_unmerged, 0), 0)
                                                                      as merge_ratio,
    o.median_first_review_hours,
    mg.median_merge_hours,
    coalesce(cm.commits, 0)                                           as commits,
    coalesce(o.active_contributors, 0)                                as active_contributors,
    m.month = cast(date_trunc('month', {{ run_time() }}) as date)     as is_partial_month
from repos as r
cross join months as m
left join opened as o           on o.repo = r.repo and o.month = m.month
left join merged as mg          on mg.repo = r.repo and mg.month = m.month
left join closed_unmerged as c  on c.repo = r.repo and c.month = m.month
left join commits as cm         on cm.repo = r.repo and cm.month = m.month

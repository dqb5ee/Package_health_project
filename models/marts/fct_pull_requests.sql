-- One row per PR created in the window. PRs still open are kept (is_open) with
-- NULL merge/close durations, never dropped or given a fake close date.
with prs as (
    select * from {{ ref('stg_pull_requests') }}
    where created_at >= {{ window_start() }}
),

-- Reviews that count as a maintainer response: not by the PR's author, not by a bot
human_reviews as (
    select r.pr_key, r.submitted_at, r.state
    from {{ ref('stg_pr_reviews') }} as r
    join prs as p on r.pr_key = p.pr_key
    where not r.is_bot
      and r.reviewer_login is distinct from p.author_login
),

review_summary as (
    select
        pr_key,
        min(submitted_at)          as first_review_at,
        bool_or(state = 'APPROVED') as has_approving_review
    from human_reviews
    group by pr_key
),

durations as (
    select
        p.*,
        p.merged_at is not null                                   as is_merged,
        p.state = 'closed' and p.merged_at is null                as is_closed_unmerged,
        p.state = 'open'                                          as is_open,
        r.first_review_at,
        coalesce(r.has_approving_review, false)                   as has_approving_review,
        date_diff('second', p.created_at, r.first_review_at) / 3600.0 as hours_to_first_review,
        date_diff('second', p.created_at, p.merged_at) / 3600.0       as hours_to_merge,
        date_diff('second', p.created_at, p.closed_at) / 3600.0       as hours_to_close
    from prs as p
    left join review_summary as r on p.pr_key = r.pr_key
)

select
    *,
    coalesce(hours_to_first_review <= 168, false)                      as reviewed_within_7d,
    is_open and updated_at < {{ run_time() }} - interval 180 days     as is_stale
from durations

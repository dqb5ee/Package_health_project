-- One row per submitted review. PENDING reviews are unsubmitted drafts with no
-- submitted_at, so they are dropped.
with reviews as (
    select
        repo,
        id                                                       as review_id,
        cast(regexp_extract(payload ->> '$.pull_request_url', '/pulls/(\d+)$', 1) as bigint)
                                                                 as pr_number,
        payload ->> '$.user.login'                               as reviewer_login,
        {{ is_bot('$.user') }}                                   as is_bot,
        payload ->> '$.state'                                    as state,
        cast(payload ->> '$.submitted_at' as timestamptz)        as submitted_at,
        cast(fetched_at as timestamptz)                          as fetched_at
    from {{ source('raw', 'raw_pr_reviews') }}
    qualify row_number() over (partition by repo, id order by fetched_at desc) = 1
)

select
    repo,
    review_id,
    pr_number,
    repo || '#' || pr_number as pr_key,
    reviewer_login,
    is_bot,
    state,
    submitted_at,
    fetched_at
from reviews
where state <> 'PENDING'

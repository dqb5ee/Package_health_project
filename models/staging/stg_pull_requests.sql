-- One row per pull request, latest fetched version.
select
    repo,
    id                                               as pr_number,
    repo || '#' || id                                as pr_key,
    payload ->> '$.user.login'                       as author_login,
    {{ is_bot('$.user') }}                           as is_bot,
    payload ->> '$.state'                            as state,
    cast(payload ->> '$.created_at' as timestamptz)  as created_at,
    cast(payload ->> '$.updated_at' as timestamptz)  as updated_at,
    cast(payload ->> '$.closed_at' as timestamptz)   as closed_at,
    cast(payload ->> '$.merged_at' as timestamptz)   as merged_at,
    cast(fetched_at as timestamptz)                  as fetched_at
from {{ source('raw', 'raw_pull_requests') }}
qualify row_number() over (partition by repo, id order by fetched_at desc) = 1

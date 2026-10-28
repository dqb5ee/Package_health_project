-- One row per commit. author.login is null when the commit email is not linked
-- to a GitHub account; is_bot is then false.
select
    repo,
    id                                                    as sha,
    repo || '@' || id                                     as commit_key,
    payload ->> '$.author.login'                          as author_login,
    {{ is_bot('$.author') }}                              as is_bot,
    cast(payload ->> '$.commit.author.date' as timestamptz) as committed_at,
    cast(fetched_at as timestamptz)                       as fetched_at
from {{ source('raw', 'raw_commits') }}
qualify row_number() over (partition by repo, id order by fetched_at desc) = 1

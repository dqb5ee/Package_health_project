-- One row per published release; drafts are unpublished and dropped.
select
    repo,
    id                                                as release_id,
    payload ->> '$.tag_name'                          as tag_name,
    cast(payload ->> '$.published_at' as timestamptz) as published_at,
    cast(payload ->> '$.prerelease' as boolean)       as prerelease,
    cast(fetched_at as timestamptz)                   as fetched_at
from {{ source('raw', 'raw_releases') }}
where not cast(payload ->> '$.draft' as boolean)
qualify row_number() over (partition by repo, id order by fetched_at desc) = 1

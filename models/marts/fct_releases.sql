-- One row per published release in the window. The gap to the previous release
-- is computed before filtering, so the first release in the window still
-- measures its gap to the release before it.
with gaps as (
    select
        *,
        date_diff(
            'day',
            lag(published_at) over (partition by repo order by published_at),
            published_at
        ) as days_since_previous
    from {{ ref('stg_releases') }}
)

select
    repo,
    release_id,
    tag_name,
    published_at,
    prerelease as is_prerelease,
    days_since_previous
from gaps
where published_at >= {{ window_start() }}

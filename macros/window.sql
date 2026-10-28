{# Shared definitions for the analysis window. #}

{% macro window_start() -%}
    cast('{{ var("window_start") }}' as timestamptz)
{%- endmacro %}

{# "Run time" is the newest fetch in the raw tables, not the clock, so a rebuild
   without new data gives identical results. #}
{% macro run_time() -%}
    (select cast(max(fetched_at) as timestamptz) from (
        select fetched_at from {{ source('raw', 'raw_commits') }}
        union all select fetched_at from {{ source('raw', 'raw_pull_requests') }}
        union all select fetched_at from {{ source('raw', 'raw_pr_reviews') }}
        union all select fetched_at from {{ source('raw', 'raw_releases') }}
    ))
{%- endmacro %}

{# The bot rule, applied to PR authors, reviewers, and commit authors. #}
{% macro is_bot(user_path) -%}
    coalesce(
        payload ->> '{{ user_path }}.type' = 'Bot'
        or payload ->> '{{ user_path }}.login' like '%[bot]',
        false
    )
{%- endmacro %}

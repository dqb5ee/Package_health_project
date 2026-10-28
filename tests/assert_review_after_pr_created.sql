-- Fails if any review was submitted before its PR was created.
select r.review_id, r.pr_key, p.created_at as pr_created_at, r.submitted_at
from {{ ref('stg_pr_reviews') }} as r
join {{ ref('stg_pull_requests') }} as p on r.pr_key = p.pr_key
where r.submitted_at < p.created_at

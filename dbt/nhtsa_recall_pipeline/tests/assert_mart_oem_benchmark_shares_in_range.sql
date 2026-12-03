-- Every share must be between 0 and 1.
{{ config(tags=['flat_weekly']) }}

select oem_group, calendar_year
from {{ ref('mart_oem_benchmark') }}
where not (
    coalesce(crash_complaint_share, 0) between 0 and 1
    and coalesce(fire_complaint_share, 0) between 0 and 1
    and coalesce(injury_complaint_share, 0) between 0 and 1
    and coalesce(nhtsa_influenced_share, 0) between 0 and 1
    and coalesce(share_campaigns_with_prior_complaints, 0) between 0 and 1
    and coalesce(share_of_industry_complaints, 0) between 0 and 1
    and coalesce(share_of_industry_campaigns, 0) between 0 and 1
)

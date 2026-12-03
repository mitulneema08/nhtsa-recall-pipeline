-- complaint_count_allocated must add up to the number of distinct complaint-vehicles in staging.
{{ config(tags=['flat_weekly']) }}

with mart as (
    select sum(complaint_count_allocated) as allocated
    from {{ ref('mart_complaints_monthly') }}
),

staging as (
    select count(distinct to_json_string(struct(odi_number, make, model_family, powertrain, model_year))) as units
    from {{ ref('stg_complaints') }}
)

select mart.allocated, staging.units
from mart cross join staging
where abs(mart.allocated - staging.units) > 0.5

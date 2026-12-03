{{ config(tags=['flat_weekly']) }}

select
    complaint_month, oem_group, make, model_family, powertrain, model_year,
    component_top, component_group, product_type, count(*) as n
from {{ ref('mart_complaints_monthly') }}
group by all
having count(*) > 1

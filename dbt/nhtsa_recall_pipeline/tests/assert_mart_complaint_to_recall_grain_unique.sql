{{ config(tags=['flat_weekly']) }}

select campaign_number, make, model_family, model_year, component_group, count(*) as n
from {{ ref('mart_complaint_to_recall') }}
group by all
having count(*) > 1

{{ config(tags=['flat_weekly']) }}

select oem_group, calendar_year, count(*) as n
from {{ ref('mart_oem_benchmark') }}
group by all
having count(*) > 1

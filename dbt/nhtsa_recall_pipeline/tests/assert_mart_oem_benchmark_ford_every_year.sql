-- Ford must have a row for every year from 1995 to the current year.
{{ config(tags=['flat_weekly']) }}

select calendar_year
from unnest(generate_array(1995, extract(year from current_date()))) as calendar_year
where calendar_year not in (
    select calendar_year from {{ ref('mart_oem_benchmark') }} where oem_group = 'Ford Motor Company'
)

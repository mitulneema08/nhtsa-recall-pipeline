-- Group complaint counts summed over groups must be at least the industry total (each complaint has at least
-- one group) and at most 1% above it (~650 complaints span two OEM groups).
{{ config(tags=['flat_weekly']) }}

select calendar_year, sum(complaint_count) as group_sum, any_value(industry_complaint_count) as industry
from {{ ref('mart_oem_benchmark') }}
group by calendar_year
having sum(complaint_count) < any_value(industry_complaint_count)
    or sum(complaint_count) > 1.01 * any_value(industry_complaint_count)

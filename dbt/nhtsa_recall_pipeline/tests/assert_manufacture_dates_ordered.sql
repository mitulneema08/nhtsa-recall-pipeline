-- The affected manufacturing period should not end before it begins. Warning only: about 280 NHTSA
-- records have this, and staging keeps the dates as filed.
{{ config(severity='warn', tags=['flat_weekly']) }}

select record_id, campaign_number, manufacture_begin_date, manufacture_end_date
from {{ ref('stg_recalls_flat') }}
where manufacture_end_date < manufacture_begin_date

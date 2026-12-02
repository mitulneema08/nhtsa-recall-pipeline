-- Cleaned model years must fall between 1949 (the oldest in the data) and the current year + 2.
{{ config(tags=['flat_weekly']) }}

select 'stg_complaints' as model_name, complaint_id as row_id, model_year
from {{ ref('stg_complaints') }}
where model_year not between 1949 and extract(year from current_date()) + 2

union all

select 'stg_recalls_flat', record_id, model_year
from {{ ref('stg_recalls_flat') }}
where model_year not between 1949 and extract(year from current_date()) + 2

-- Injury, death and affected-unit counts can't be negative.
{{ config(tags=['flat_weekly']) }}

select 'stg_complaints' as model_name, complaint_id as row_id
from {{ ref('stg_complaints') }}
where injured_count < 0 or death_count < 0 or mileage < 0 or occurrences < 0

union all

select 'stg_recalls_flat', record_id
from {{ ref('stg_recalls_flat') }}
where potentially_affected < 0

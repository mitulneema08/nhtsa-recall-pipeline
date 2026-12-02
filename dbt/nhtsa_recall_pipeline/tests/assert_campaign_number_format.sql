-- Campaign numbers should look like 24V635000 or 21V00H000: 2-digit year, type letter, 6 letters/digits.
-- Warning only: NHTSA's historical numbering isn't fully consistent.
{{ config(severity='warn', tags=['flat_weekly']) }}

select campaign_number, count(*) as n
from {{ ref('stg_recalls_flat') }}
where not regexp_contains(campaign_number, r'^\d{2}[A-Z][0-9A-Z]{6}$')
group by campaign_number

-- Cross-source check: every campaign in the API-based stg_recalls should also be in stg_recalls_flat.
-- Warning only: the API feed is daily and the flat file weekly, so a brand-new campaign can be missing for a few days.
{{ config(severity='warn', tags=['flat_weekly']) }}

select distinct a.campaign_number
from {{ ref('stg_recalls') }} as a
left join {{ ref('stg_recalls_flat') }} as f
    on a.campaign_number = f.campaign_number
where f.campaign_number is null

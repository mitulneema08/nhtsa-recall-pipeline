-- One mart row per distinct campaign in staging.
{{ config(tags=['flat_weekly']) }}

select
    (select count(*) from {{ ref('mart_recall_campaigns') }}) as mart_rows,
    (select count(distinct campaign_number) from {{ ref('stg_recalls_flat') }}) as staging_campaigns
from (select 1)
where (select count(*) from {{ ref('mart_recall_campaigns') }})
    != (select count(distinct campaign_number) from {{ ref('stg_recalls_flat') }})

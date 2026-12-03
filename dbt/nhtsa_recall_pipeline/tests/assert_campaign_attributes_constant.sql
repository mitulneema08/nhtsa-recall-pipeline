-- mart_recall_campaigns takes these with any_value, which is only exact if they never vary within a campaign.
{{ config(tags=['flat_weekly']) }}

select campaign_number
from {{ ref('stg_recalls_flat') }}
group by campaign_number
having count(distinct potentially_affected) > 1
    or count(distinct report_received_date) > 1
    or count(distinct recall_type_code) > 1
    or count(distinct coalesce(influenced_by, '')) > 1
    or count(distinct coalesce(defect_summary, '')) > 1

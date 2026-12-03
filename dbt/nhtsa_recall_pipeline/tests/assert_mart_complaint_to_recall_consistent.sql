-- Internal consistency of the complaint-to-recall links.
{{ config(tags=['flat_weekly']) }}

select campaign_number, make, model_family, model_year, component_group
from {{ ref('mart_complaint_to_recall') }}
where days_first_complaint_to_recall < 0
    or complaints_12m_before_recall > complaints_before_recall
    or first_complaint_date >= report_received_date
    or (has_prior_complaints and not has_model_match)
    or (has_prior_complaints and first_complaint_date is null)
    or (not has_prior_complaints and first_complaint_date is not null)

{{
    config(
        cluster_by=['report_year', 'is_ford'],
        tags=['flat_weekly'],
    )
}}

-- Grain: one row per recall campaign (all recall types). Report date, recall type, influenced_by,
-- potentially_affected and the summary texts are constant within a campaign in NHTSA's data, so any_value
-- is exact (tests/assert_campaign_attributes_constant.sql guards this). Lists are '; '-joined strings rather
-- than arrays because Power BI's BigQuery connector handles repeated fields poorly.

with recalls as (

    select * from {{ ref('stg_recalls_flat') }}

),

primary_oem as (

    -- The OEM group covering the most rows of the campaign (ties broken alphabetically).
    select campaign_number, oem_group as primary_oem_group
    from recalls
    group by campaign_number, oem_group
    qualify row_number() over (partition by campaign_number order by count(*) desc, oem_group) = 1

)

select
    r.campaign_number,
    any_value(r.recall) as recall,
    any_value(r.recall_type_code) as recall_type_code,
    min(r.report_received_date) as first_report_date,
    extract(year from min(r.report_received_date)) as report_year,
    min(r.owner_notification_date) as first_owner_notification_date,
    any_value(r.influenced_by) as influenced_by,
    any_value(r.influenced_by) in ('ODI', 'OVSC') as is_nhtsa_influenced,
    any_value(r.potentially_affected) as potentially_affected,
    string_agg(distinct r.manufacturer_name, '; ' order by r.manufacturer_name) as manufacturer_names,
    string_agg(distinct r.make, '; ' order by r.make) as makes,
    count(distinct r.make) as make_count,
    string_agg(distinct r.oem_group, '; ' order by r.oem_group) as oem_groups,
    any_value(p.primary_oem_group) as primary_oem_group,
    logical_or(r.oem_group = 'Ford Motor Company') as is_ford,
    string_agg(distinct r.model_family, '; ' order by r.model_family) as model_families,
    count(distinct r.model_family) as model_family_count,
    string_agg(distinct r.powertrain, '; ' order by r.powertrain) as powertrains,
    min(r.model_year) as model_year_min,
    max(r.model_year) as model_year_max,
    string_agg(distinct r.component_group, '; ' order by r.component_group) as component_groups,
    string_agg(distinct r.component_top, '; ' order by r.component_top) as component_tops,
    count(distinct r.component) as component_count,
    logical_or(r.is_do_not_drive) as is_do_not_drive,
    logical_or(r.is_park_outside) as is_park_outside,
    count(*) as record_count,
    any_value(r.defect_summary) as defect_summary,
    any_value(r.consequence_summary) as consequence_summary,
    any_value(r.corrective_action) as corrective_action
from recalls as r
left join primary_oem as p
    on r.campaign_number = p.campaign_number
group by r.campaign_number

{{
    config(
        cluster_by=['make', 'model_family', 'model_year'],
        tags=['flat_weekly'],
    )
}}

-- Grain: one row per vehicle recall campaign x make x model_family x model_year x component_group
-- (recall_type_code = 'V', known model year, reported 1995 or later — complaint data starts in 1995).
--
-- Each recall key is linked to complaints with the same make + model_family + model_year + component_group.
-- Links are not exclusive: a complaint matches every campaign with the same key, so never sum complaint
-- counts across campaigns. days_first_complaint_to_recall is an UPPER BOUND on how early the defect was
-- reported: the earliest matching complaint may concern a different problem in the same component group.

with recall_keys as (

    select
        campaign_number,
        any_value(recall) as recall,
        min(report_received_date) as report_received_date,
        any_value(oem_group) as oem_group,
        make,
        model_family,
        string_agg(distinct powertrain, '; ' order by powertrain) as powertrains,
        model_year,
        component_group
    from {{ ref('stg_recalls_flat') }}
    where recall_type_code = 'V'
        and model_year is not null
        and report_received_date >= date '1995-01-01'
    group by campaign_number, make, model_family, model_year, component_group

),

complaint_units as (

    -- One row per complaint x link key, dated by its (earliest) received date, with flags combined.
    select
        odi_number,
        make,
        model_family,
        model_year,
        component_group,
        min(received_date) as received_date,
        logical_or(is_crash) as is_crash,
        logical_or(is_fire) as is_fire,
        max(injured_count) > 0 as has_injury,
        max(death_count) > 0 as has_death
    from {{ ref('stg_complaints') }}
    where model_year is not null
    group by odi_number, make, model_family, model_year, component_group

),

complaint_days as (

    -- Daily counts per link key. Each complaint has one date per key, so summing days gives exact
    -- distinct-complaint counts over any date range.
    select
        make,
        model_family,
        model_year,
        component_group,
        received_date,
        count(*) as complaints,
        countif(is_crash) as crash_complaints,
        countif(is_fire) as fire_complaints,
        countif(has_injury) as injury_complaints,
        countif(has_death) as death_complaints
    from complaint_units
    group by all

),

model_matches as (

    -- Vehicles with any complaint at all, regardless of component or date.
    select distinct make, model_family, model_year
    from {{ ref('stg_complaints') }}
    where model_year is not null

),

linked as (

    select
        k.campaign_number,
        k.make,
        k.model_family,
        k.model_year,
        k.component_group,
        sum(if(d.received_date < k.report_received_date, d.complaints, 0)) as complaints_before_recall,
        sum(if(d.received_date >= date_sub(k.report_received_date, interval 365 day)
               and d.received_date < k.report_received_date, d.complaints, 0)) as complaints_12m_before_recall,
        sum(if(d.received_date >= k.report_received_date
               and d.received_date < date_add(k.report_received_date, interval 365 day), d.complaints, 0))
            as complaints_12m_after_recall,
        min(if(d.received_date < k.report_received_date, d.received_date, null)) as first_complaint_date,
        max(if(d.received_date < k.report_received_date, d.received_date, null)) as last_complaint_before_recall,
        sum(if(d.received_date < k.report_received_date, d.crash_complaints, 0)) as crash_complaints_before,
        sum(if(d.received_date < k.report_received_date, d.fire_complaints, 0)) as fire_complaints_before,
        sum(if(d.received_date < k.report_received_date, d.injury_complaints, 0)) as injury_complaints_before,
        sum(if(d.received_date < k.report_received_date, d.death_complaints, 0)) as death_complaints_before
    from recall_keys as k
    left join complaint_days as d
        on k.make = d.make
        and k.model_family = d.model_family
        and k.model_year = d.model_year
        and k.component_group = d.component_group
        and d.received_date < date_add(k.report_received_date, interval 365 day)
    group by k.campaign_number, k.make, k.model_family, k.model_year, k.component_group

)

select
    k.campaign_number,
    k.recall,
    k.report_received_date,
    k.oem_group,
    k.oem_group = 'Ford Motor Company' as is_ford,
    k.make,
    k.model_family,
    k.powertrains,
    k.model_year,
    k.component_group,
    m.make is not null as has_model_match,
    l.complaints_before_recall > 0 as has_prior_complaints,
    l.complaints_before_recall,
    l.complaints_12m_before_recall,
    l.complaints_12m_after_recall,
    l.first_complaint_date,
    l.last_complaint_before_recall,
    date_diff(k.report_received_date, l.first_complaint_date, day) as days_first_complaint_to_recall,
    l.crash_complaints_before,
    l.fire_complaints_before,
    l.injury_complaints_before,
    l.death_complaints_before
from recall_keys as k
inner join linked as l
    on k.campaign_number = l.campaign_number
    and k.make = l.make
    and k.model_family = l.model_family
    and k.model_year = l.model_year
    and k.component_group = l.component_group
left join model_matches as m
    on k.make = m.make
    and k.model_family = m.model_family
    and k.model_year = m.model_year

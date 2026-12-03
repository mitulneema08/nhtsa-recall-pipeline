{{ config(tags=['flat_weekly']) }}

-- Grain: one row per oem_group x calendar_year (1995 to the current year), vehicles only
-- (complaints with product_type 'V', recalls with recall_type_code 'V'). Every group gets a row for every
-- year so Ford can be compared with the industry or any peer.
--
-- There is no sales or vehicles-in-operation data, so raw counts favour high-volume OEMs; the shares and
-- ratios (crash share, NHTSA-influenced share, days to recall, complaints per campaign) are the comparable
-- measures. industry_* columns are distinct counts across the whole industry, not sums of groups: 4,343
-- campaigns span several makes and ~650 complaints span two OEM groups.

with years as (

    select calendar_year
    from unnest(generate_array(1995, extract(year from current_date()))) as calendar_year

),

complaints as (

    -- One row per complaint x OEM group, flags combined across component rows.
    select
        odi_number,
        oem_group,
        extract(year from min(received_date)) as calendar_year,
        logical_or(is_crash) as is_crash,
        logical_or(is_fire) as is_fire,
        max(injured_count) > 0 as has_injury,
        max(death_count) as deaths
    from {{ ref('stg_complaints') }}
    where product_type = 'V'
    group by odi_number, oem_group

),

campaign_groups as (

    -- One row per vehicle campaign x OEM group it includes.
    select distinct s.campaign_number, s.oem_group
    from {{ ref('stg_recalls_flat') }} as s
    where s.recall_type_code = 'V'

),

campaigns as (

    select
        g.campaign_number,
        g.oem_group,
        c.report_year as calendar_year,
        c.potentially_affected,
        c.is_nhtsa_influenced,
        c.is_do_not_drive,
        c.is_park_outside
    from campaign_groups as g
    inner join {{ ref('mart_recall_campaigns') }} as c
        on g.campaign_number = c.campaign_number

),

campaign_links as (

    -- Campaign x OEM group level link results: the earliest linked complaint across the campaign's keys.
    select
        campaign_number,
        oem_group,
        extract(year from min(report_received_date)) as calendar_year,
        logical_or(has_prior_complaints) as has_prior_complaints,
        max(days_first_complaint_to_recall) as days_first_complaint_to_recall
    from {{ ref('mart_complaint_to_recall') }}
    group by campaign_number, oem_group

),

complaint_stats as (

    select
        oem_group,
        calendar_year,
        count(*) as complaint_count,
        countif(is_crash) as crash_complaints,
        countif(is_fire) as fire_complaints,
        countif(has_injury) as injury_complaints,
        sum(deaths) as deaths
    from complaints
    group by oem_group, calendar_year

),

campaign_stats as (

    select
        oem_group,
        calendar_year,
        count(*) as campaign_count,
        sum(potentially_affected) as potentially_affected_units,
        countif(is_nhtsa_influenced) as nhtsa_influenced_campaigns,
        countif(is_do_not_drive) as do_not_drive_campaigns,
        countif(is_park_outside) as park_outside_campaigns
    from campaigns
    group by oem_group, calendar_year

),

link_stats as (

    select
        oem_group,
        calendar_year,
        count(*) as linked_campaigns,
        countif(has_prior_complaints) as campaigns_with_prior_complaints,
        approx_quantiles(days_first_complaint_to_recall, 2 ignore nulls)[offset(1)]
            as median_days_first_complaint_to_recall
    from campaign_links
    group by oem_group, calendar_year

),

industry_complaints as (

    select calendar_year, count(distinct odi_number) as industry_complaint_count
    from complaints
    group by calendar_year

),

industry_campaigns as (

    -- Each campaign once, however many OEM groups it includes.
    select
        calendar_year,
        count(*) as industry_campaign_count,
        sum(potentially_affected) as industry_potentially_affected_units
    from (select distinct campaign_number, calendar_year, potentially_affected from campaigns)
    group by calendar_year

),

industry as (

    select
        y.calendar_year,
        coalesce(ic.industry_complaint_count, 0) as industry_complaint_count,
        coalesce(ip.industry_campaign_count, 0) as industry_campaign_count,
        coalesce(ip.industry_potentially_affected_units, 0) as industry_potentially_affected_units
    from years as y
    left join industry_complaints as ic
        on y.calendar_year = ic.calendar_year
    left join industry_campaigns as ip
        on y.calendar_year = ip.calendar_year

),

oem_groups as (

    select oem_group from complaints
    union distinct
    select oem_group from campaigns

)

select
    g.oem_group,
    g.oem_group = 'Ford Motor Company' as is_ford,
    y.calendar_year,
    coalesce(cs.complaint_count, 0) as complaint_count,
    safe_divide(cs.crash_complaints, cs.complaint_count) as crash_complaint_share,
    safe_divide(cs.fire_complaints, cs.complaint_count) as fire_complaint_share,
    safe_divide(cs.injury_complaints, cs.complaint_count) as injury_complaint_share,
    coalesce(cs.deaths, 0) as deaths,
    coalesce(ps.campaign_count, 0) as campaign_count,
    coalesce(ps.potentially_affected_units, 0) as potentially_affected_units,
    safe_divide(ps.nhtsa_influenced_campaigns, ps.campaign_count) as nhtsa_influenced_share,
    coalesce(ps.do_not_drive_campaigns, 0) as do_not_drive_campaigns,
    coalesce(ps.park_outside_campaigns, 0) as park_outside_campaigns,
    ls.median_days_first_complaint_to_recall,
    safe_divide(ls.campaigns_with_prior_complaints, ls.linked_campaigns) as share_campaigns_with_prior_complaints,
    safe_divide(cs.complaint_count, ps.campaign_count) as complaints_per_campaign,
    i.industry_complaint_count,
    i.industry_campaign_count,
    i.industry_potentially_affected_units,
    safe_divide(cs.complaint_count, i.industry_complaint_count) as share_of_industry_complaints,
    safe_divide(ps.campaign_count, i.industry_campaign_count) as share_of_industry_campaigns
from oem_groups as g
cross join years as y
inner join industry as i
    on y.calendar_year = i.calendar_year
left join complaint_stats as cs
    on g.oem_group = cs.oem_group and y.calendar_year = cs.calendar_year
left join campaign_stats as ps
    on g.oem_group = ps.oem_group and y.calendar_year = ps.calendar_year
left join link_stats as ls
    on g.oem_group = ls.oem_group and y.calendar_year = ls.calendar_year

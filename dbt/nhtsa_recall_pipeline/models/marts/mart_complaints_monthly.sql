{{
    config(
        partition_by={'field': 'complaint_month', 'data_type': 'date', 'granularity': 'month'},
        cluster_by=['oem_group', 'make', 'model_family', 'component_group'],
        tags=['flat_weekly'],
    )
}}

-- Grain: oem_group x make x model_family x powertrain x model_year x component_top x component_group
-- x product_type x complaint_month.
-- complaint_count (and the harm counts) are distinct complaints per row and are NOT additive across
-- components: 22.7% of complaints name more than one component. complaint_count_allocated splits each
-- complaint-vehicle equally across its rows, so it sums correctly across every dimension.

with complaint_rows as (

    -- One row per complaint x vehicle x component x month. Flags are combined per complaint (a few hundred
    -- complaints carry different values on different component rows).
    select
        odi_number,
        oem_group,
        make,
        model_family,
        powertrain,
        model_year,
        component_top,
        component_group,
        product_type,
        date_trunc(received_date, month) as complaint_month,
        logical_or(is_crash) as is_crash,
        logical_or(is_fire) as is_fire,
        max(injured_count) as injured_count,
        max(death_count) as death_count
    from {{ ref('stg_complaints') }}
    group by all

),

allocated as (

    select
        *,
        1 / count(*) over (
            partition by odi_number, make, model_family, powertrain, model_year
        ) as complaint_weight
    from complaint_rows

)

select
    complaint_month,
    oem_group,
    make,
    model_family,
    powertrain,
    model_year,
    component_top,
    component_group,
    product_type,
    count(distinct odi_number) as complaint_count,
    sum(complaint_weight) as complaint_count_allocated,
    count(distinct if(is_crash, odi_number, null)) as crash_complaint_count,
    count(distinct if(is_fire, odi_number, null)) as fire_complaint_count,
    count(distinct if(injured_count > 0, odi_number, null)) as injury_complaint_count,
    count(distinct if(death_count > 0, odi_number, null)) as death_complaint_count,
    sum(injured_count) as injured_people,
    sum(death_count) as deaths
from allocated
group by all

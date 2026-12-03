{{
    config(
        materialized='table',
        partition_by={'field': 'received_date', 'data_type': 'date', 'granularity': 'month'},
        cluster_by=['make', 'model', 'model_year', 'component_top'],
        tags=['flat_weekly'],
    )
}}

-- Grain: one row per complaint x component (complaint_id is unique). A complaint that names several
-- components appears once per component, so count complaints with COUNT(DISTINCT odi_number).
-- Dropped on purpose: VEHICLE_OPERATOR (a person's name), DEALER_NAME/TEL/CITY/STATE/ZIP and the partial VIN.

with source as (

    select * from {{ source('nhtsa_silver', 'raw_complaints') }}

),

cleaned as (

    select
        cast(CMPLID as int64) as complaint_id,
        cast(ODINO as int64) as odi_number,
        trim(MFR_NAME) as manufacturer_name,
        -- 24 complaints have no make/model at all (the vehicle is only named in the free text); they use
        -- NHTSA's own 'UNKNOWN' make value rather than NULL so they still count and group consistently.
        coalesce({{ flat_name('MAKETXT') }}, 'UNKNOWN') as make,
        coalesce({{ flat_name('MODELTXT') }}, 'UNKNOWN') as model,
        {{ flat_model_year('YEARTXT') }} as model_year,
        {{ flat_component('COMPDESC') }} as component,

        parse_date('%Y%m%d', LDATE) as received_date,
        {{ flat_date('FAILDATE') }} as raw_incident_date,
        {{ flat_date('DATEA') }} as added_date,
        {{ flat_date('PURCH_DT') }} as purchase_date,
        {{ flat_date('MANUF_DT') }} as manufacture_date,

        {{ flat_flag('CRASH') }} as is_crash,
        {{ flat_flag('FIRE') }} as is_fire,
        cast(INJURED as int64) as injured_count,
        cast(DEATHS as int64) as death_count,
        {{ flat_flag('POLICE_RPT_YN') }} as is_police_reported,
        {{ flat_flag('MEDICAL_ATTN') }} as has_medical_attention,
        {{ flat_flag('VEHICLES_TOWED_YN') }} as was_towed,
        {{ flat_flag('ORIG_OWNER_YN') }} as is_original_owner,
        {{ flat_flag('ANTI_BRAKES_YN') }} as has_anti_lock_brakes,
        {{ flat_flag('CRUISE_CONT_YN') }} as has_cruise_control,
        {{ flat_flag('ORIG_EQUIP_YN') }} as is_original_equipment,
        {{ flat_flag('REPAIRED_YN') }} as was_tire_repaired,

        -- NHTSA filled blank numerics with 0 in 2021: 0 miles / 0 cylinders mean "not reported".
        -- Speed 0 is kept because a stationary vehicle is a real answer.
        -- Negative mileage/occurrences (7 rows, e.g. -95000 miles) are entry errors and become NULL.
        if(cast(MILES as int64) > 0, cast(MILES as int64), null) as mileage,
        if(cast(OCCURENCES as int64) >= 0, cast(OCCURENCES as int64), null) as occurrences,
        cast(VEH_SPEED as int64) as vehicle_speed_mph,
        nullif(cast(NUM_CYLS as int64), 0) as cylinder_count,

        DRIVE_TRAIN as drive_train,
        FUEL_SYS as fuel_system,
        FUEL_TYPE as fuel_type,
        TRANS_TYPE as transmission_type,
        DOT as tire_dot,
        TIRE_SIZE as tire_size,
        LOC_OF_TIRE as tire_location,
        TIRE_FAIL_TYPE as tire_failure_type,
        SEAT_TYPE as child_seat_type,
        RESTRAINT_TYPE as restraint_type,
        CITY as consumer_city,
        STATE as consumer_state,
        STATE_OF_INCIDENT as incident_state,
        CMPL_TYPE as complaint_type,
        PROD_TYPE as product_type,
        CDESCR as complaint_description

    from source

)

select
    c.complaint_id,
    c.odi_number,
    c.manufacturer_name,
    c.make,
    c.model,
    c.model_year,
    coalesce(mf.model_family, c.model) as model_family,
    mf.powertrain,
    coalesce(og.oem_group, 'OTHER') as oem_group,
    c.component,
    {{ component_top('c.component') }} as component_top,
    {{ component_group_from_maps() }} as component_group,

    c.received_date,
    -- An incident can't happen after NHTSA received the complaint about it.
    if(c.raw_incident_date <= c.received_date, c.raw_incident_date, null) as incident_date,
    c.added_date,
    c.purchase_date,
    c.manufacture_date,

    c.is_crash,
    c.is_fire,
    c.injured_count,
    c.death_count,
    c.is_police_reported,
    c.has_medical_attention,
    c.was_towed,
    c.is_original_owner,
    c.has_anti_lock_brakes,
    c.has_cruise_control,
    c.is_original_equipment,
    c.was_tire_repaired,

    c.mileage,
    c.occurrences,
    c.vehicle_speed_mph,
    c.cylinder_count,

    c.drive_train,
    c.fuel_system,
    c.fuel_type,
    c.transmission_type,
    c.tire_dot,
    c.tire_size,
    c.tire_location,
    c.tire_failure_type,
    c.child_seat_type,
    c.restraint_type,
    c.consumer_city,
    c.consumer_state,
    c.incident_state,
    c.complaint_type,
    c.product_type,
    c.complaint_description

from cleaned as c
left join {{ ref('model_family_map') }} as mf
    on c.make = mf.make
    and c.model = mf.model
left join {{ ref('oem_group_map') }} as og
    on c.make = og.make
left join {{ ref('component_map') }} as level2_map
    on {{ component_level2('c.component') }} = level2_map.component_path
left join {{ ref('component_map') }} as top_map
    on {{ component_top('c.component') }} = top_map.component_path

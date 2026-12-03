{{
    config(
        materialized='table',
        cluster_by=['make', 'model', 'campaign_number'],
        tags=['flat_weekly'],
    )
}}

-- Grain: one row per NHTSA recall record (record_id is unique). A campaign has one row per
-- make x model x model year x component x part, and rows can differ only in part numbers or manufacture
-- dates, so they are not deduplicated. Count recalls with COUNT(DISTINCT campaign_number).

with source as (

    select * from {{ source('nhtsa_silver', 'raw_recalls_flat') }}

),

cleaned as (

    select
        cast(RECORD_ID as int64) as record_id,
        trim(CAMPNO) as campaign_number,
        {{ flat_name('MAKETXT') }} as make,
        {{ flat_name('MODELTXT') }} as model,
        {{ flat_model_year('YEARTXT') }} as model_year,
        MFGCAMPNO as mfr_campaign_number,
        {{ flat_component('COMPNAME') }} as component,
        trim(MFGNAME) as manufacturer_name,
        RCLTYPECD as recall_type_code,
        cast(POTAFF as int64) as potentially_affected,
        INFLUENCED_BY as influenced_by,
        MFGTXT as recalled_item_manufacturers,

        parse_date('%Y%m%d', RCDATE) as report_received_date,
        -- Future owner-notification dates are kept: they are scheduled mailings.
        {{ flat_date('ODATE') }} as owner_notification_date,
        {{ flat_date('BGMAN') }} as manufacture_begin_date,
        {{ flat_date('ENDMAN') }} as manufacture_end_date,
        {{ flat_date('DATEA') }} as record_created_date,

        RPNO as regulation_part_number,
        FMVSS as fmvss,
        DESC_DEFECT as defect_summary,
        CONEQUENCE_DEFECT as consequence_summary,
        CORRECTIVE_ACTION as corrective_action,
        NOTES as notes,
        RCL_CMPT_ID as recall_component_id,
        MFR_COMP_NAME as mfr_component_name,
        MFR_COMP_DESC as mfr_component_description,
        MFR_COMP_PTNO as mfr_component_part_number,
        {{ flat_flag('DO_NOT_DRIVE', yes='Yes', no='No') }} as is_do_not_drive,
        {{ flat_flag('PARK_OUTSIDE', yes='Yes', no='No') }} as is_park_outside

    from source

)

select
    r.record_id,
    r.campaign_number,
    -- Same convention as stg_recalls: drop the block-of-1000 padding (24V635000 -> 24V635).
    substr(r.campaign_number, 1, length(r.campaign_number) - 3) as recall,
    r.make,
    r.model,
    r.model_year,
    coalesce(mf.model_family, r.model) as model_family,
    mf.powertrain,
    coalesce(og.oem_group, 'OTHER') as oem_group,
    r.mfr_campaign_number,
    r.component,
    {{ component_top('r.component') }} as component_top,
    {{ component_group_from_maps() }} as component_group,
    r.manufacturer_name,
    r.recall_type_code,
    r.potentially_affected,
    r.influenced_by,
    r.recalled_item_manufacturers,
    r.report_received_date,
    r.owner_notification_date,
    r.manufacture_begin_date,
    r.manufacture_end_date,
    r.record_created_date,
    r.regulation_part_number,
    r.fmvss,
    r.defect_summary,
    r.consequence_summary,
    r.corrective_action,
    r.notes,
    r.recall_component_id,
    r.mfr_component_name,
    r.mfr_component_description,
    r.mfr_component_part_number,
    r.is_do_not_drive,
    r.is_park_outside

from cleaned as r
left join {{ ref('model_family_map') }} as mf
    on r.make = mf.make
    and r.model = mf.model
left join {{ ref('oem_group_map') }} as og
    on r.make = og.make
left join {{ ref('component_map') }} as level2_map
    on {{ component_level2('r.component') }} = level2_map.component_path
left join {{ ref('component_map') }} as top_map
    on {{ component_top('r.component') }} = top_map.component_path

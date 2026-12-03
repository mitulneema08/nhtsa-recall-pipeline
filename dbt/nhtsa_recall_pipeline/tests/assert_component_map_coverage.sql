-- Every component_top in staging should be in the component_map seed. Warning only: an unmapped value
-- (e.g. a new NHTSA category) still lands in 'UNKNOWN OR OTHER', but should be added to the seed.
{{ config(severity='warn', tags=['flat_weekly']) }}

with tops as (
    select distinct 'complaints' as source, component_top from {{ ref('stg_complaints') }}
    union distinct
    select distinct 'recalls', component_top from {{ ref('stg_recalls_flat') }}
)

select t.source, t.component_top
from tops as t
left join {{ ref('component_map') }} as m
    on t.component_top = m.component_path
where m.component_path is null

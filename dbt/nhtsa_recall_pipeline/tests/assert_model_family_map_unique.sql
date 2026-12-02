-- Each (make, model) may appear only once in the seed, or the staging joins would duplicate rows.
{{ config(tags=['flat_weekly']) }}

select make, model, count(*) as n
from {{ ref('model_family_map') }}
group by make, model
having count(*) > 1

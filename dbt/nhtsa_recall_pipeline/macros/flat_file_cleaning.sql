{#
    Cleaning helpers for NHTSA flat-file columns (raw_complaints, raw_recalls_flat), which land as STRING.
    Rules come from the Phase 6 profiling (scripts/profile_flat_files.py).
#}

{# YYYYMMDD -> DATE. Unparseable values and placeholders before 1950 (e.g. 19000101, 19010101) become NULL. #}
{% macro flat_date(column) -%}
    case
        when safe.parse_date('%Y%m%d', {{ column }}) >= date '1950-01-01'
            then safe.parse_date('%Y%m%d', {{ column }})
    end
{%- endmacro %}

{# Model year -> INT64. 9999 ("unknown"), NULL and anything that isn't a 19xx/20xx year become NULL. #}
{% macro flat_model_year(column) -%}
    if(regexp_contains({{ column }}, r'^(19|20)\d{2}$'), cast({{ column }} as int64), null)
{%- endmacro %}

{# Flag -> BOOL. Matches the given yes/no codes exactly; blanks and anything else become NULL. #}
{% macro flat_flag(column, yes='Y', no='N') -%}
    case {{ column }} when '{{ yes }}' then true when '{{ no }}' then false end
{%- endmacro %}

{# Make/model text -> trimmed uppercase, so 'MERCEDES-BENz' and ' Explorer ' match their canonical spellings. #}
{% macro flat_name(column) -%}
    upper(trim({{ column }}))
{%- endmacro %}

{#
    Component path -> uppercase with spaces around ':' removed, so
    'ELECTRICAL SYSTEM: INSTRUMENT CLUSTER/PANEL' and 'ELECTRICAL SYSTEM:INSTRUMENT CLUSTER/PANEL' match.
    Missing components become NHTSA's own 'UNKNOWN OR OTHER' category.
#}
{% macro flat_component(column) -%}
    coalesce(nullif(regexp_replace(upper(trim({{ column }})), r'\s*:\s*', ':'), ''), 'UNKNOWN OR OTHER')
{%- endmacro %}

{# Top level of a cleaned component path: the text before the first ':'. #}
{% macro component_top(component_expression) -%}
    split({{ component_expression }}, ':')[offset(0)]
{%- endmacro %}

{# First two levels of a cleaned component path ('A:B:C' -> 'A:B'); NULL when the path has only one level. #}
{% macro component_level2(component_expression) -%}
    regexp_extract({{ component_expression }}, r'^[^:]+:[^:]+')
{%- endmacro %}

{#
    Shared component group from the component_map seed: a two-level override (e.g.
    'ELECTRICAL SYSTEM:PROPULSION SYSTEM') wins over the top-level mapping; unmapped values become
    'UNKNOWN OR OTHER'. Expects the seed joined twice as `level2_map` and `top_map`.
#}
{% macro component_group_from_maps(level2_alias='level2_map', top_alias='top_map') -%}
    coalesce({{ level2_alias }}.component_group, {{ top_alias }}.component_group, 'UNKNOWN OR OTHER')
{%- endmacro %}

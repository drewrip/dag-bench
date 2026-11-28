{#
  Sink fan-out for the microbenchmarks (m01-m08). Each micro prebakes 16 sink
  models sink_1..sink_16 over its shared view common_node; the first N are enabled:

    DAGBENCH_MICRO_SINKS=5 dbt build          # environment variable
    dbt build --vars '{micro_sinks: 5}'       # or a dbt var (wins over the env var)

  N defaults to 3 and must be an integer in 1..16. Disabled sinks (and their
  tests) drop out of the manifest entirely. Each sink starts with
    {{ config(enabled=dagbench_micro_sink_enabled(k)) }}
#}

{% macro dagbench_micro_sinks() -%}
{%- set raw = var('micro_sinks', env_var('DAGBENCH_MICRO_SINKS', '3')) | string | trim -%}
{%- if not raw.isdigit() or (raw | int) < 1 or (raw | int) > 16 -%}
{{ exceptions.raise_compiler_error("micro_sinks / DAGBENCH_MICRO_SINKS must be an integer in 1..16, got '" ~ raw ~ "'") }}
{%- endif -%}
{{ return(raw | int) }}
{%- endmacro %}

{% macro dagbench_micro_sink_enabled(k) -%}
{{ return(dagbench_micro_sinks() >= k) }}
{%- endmacro %}

{#
  Materialization of common_node (utils/micro_bench.py sweeps it):

    dbt run --vars '{micro_common: table}'    # or DAGBENCH_MICRO_COMMON=table

  Must be `view` (default) or `table`. common_node starts with
    {{ config(materialized=dagbench_micro_common_materialization()) }}
#}
{% macro dagbench_micro_common_materialization() -%}
{%- set raw = var('micro_common', env_var('DAGBENCH_MICRO_COMMON', 'view')) | string | trim | lower -%}
{%- if raw not in ('view', 'table') -%}
{{ exceptions.raise_compiler_error("micro_common / DAGBENCH_MICRO_COMMON must be 'view' or 'table', got '" ~ raw ~ "'") }}
{%- endif -%}
{{ return(raw) }}
{%- endmacro %}

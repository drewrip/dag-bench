{{ config(enabled=dagbench_micro_sink_enabled(15)) }}
select count(*) as n, sum(revenue) as revenue
from {{ ref('common_node') }}
where supplier_no between 71 and 75

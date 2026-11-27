{{ config(enabled=dagbench_micro_sink_enabled(6)) }}
select count(*) as n, sum(revenue) as revenue
from {{ ref('common_node') }}
where supplier_no not between 26 and 30

{{ config(enabled=dagbench_micro_sink_enabled(11)) }}
select count(*) as n, sum(revenue) as revenue
from {{ ref('common_node') }}
where supplier_no not between 51 and 55

{{ config(enabled=dagbench_micro_sink_enabled(5)) }}
select count(*) as n, sum(revenue) as revenue
from {{ ref('common_node') }}
where supplier_no not between 21 and 25

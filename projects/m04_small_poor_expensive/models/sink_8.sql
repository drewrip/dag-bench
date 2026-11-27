{{ config(enabled=dagbench_micro_sink_enabled(8)) }}
select count(*) as n, sum(total_revenue) as total_revenue, max(rolling_revenue) as rolling_revenue
from {{ ref('common_node') }}
where supplier_no not between 36 and 40

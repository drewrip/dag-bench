{{ config(enabled=dagbench_micro_sink_enabled(14)) }}
select count(*) as n, sum(revenue) as revenue, max(rolling_revenue) as rolling_revenue
from {{ ref('common_node') }}
where supplier_no not between 66 and 70

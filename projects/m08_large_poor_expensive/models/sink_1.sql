{{ config(enabled=dagbench_micro_sink_enabled(1)) }}
select count(*) as n, sum(revenue) as revenue, max(rolling_revenue) as rolling_revenue
from {{ ref('common_node') }}
where supplier_no not between 1 and 5

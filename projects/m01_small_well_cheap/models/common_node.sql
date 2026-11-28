{{ config(materialized=dagbench_micro_common_materialization()) }}
with core as (
    select l.l_suppkey as supplier_no, l.l_orderkey, l.l_linenumber, o.o_orderdate,
           cast(l.l_extendedprice * (1 - l.l_discount) as double precision) as revenue
    from {{ source('tpch', 'lineitem') }} l
    join {{ source('tpch', 'orders') }} o on l.l_orderkey = o.o_orderkey
)
select supplier_no,
       count(*) as n,
       sum(revenue) as total_revenue
from core
group by supplier_no

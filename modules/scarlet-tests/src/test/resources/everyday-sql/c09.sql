-- dbt: CTE with rename
with orders as (select o_orderkey, o_totalprice from orders) select o_orderkey from orders order by o_orderkey limit 3

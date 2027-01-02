-- dbt: CTE with date filter
with recent as (select * from orders where o_orderdate >= date '1995-01-10') select count(*) c from recent

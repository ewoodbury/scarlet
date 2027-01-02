-- dbt: incremental-style where
select * from orders where o_orderdate > date '1995-01-05' order by o_orderkey limit 3

-- DuckDB docs: date_diff
select date_diff('day', date '1995-01-01', o_orderdate) d from orders order by o_orderkey limit 3

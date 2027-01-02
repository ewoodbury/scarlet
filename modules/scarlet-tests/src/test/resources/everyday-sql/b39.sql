-- DuckDB docs: date functions
select year(o_orderdate) y, month(o_orderdate) m, day(o_orderdate) d from orders order by o_orderkey limit 3

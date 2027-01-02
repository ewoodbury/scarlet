-- DuckDB docs: window lag and lead
select o_orderkey, lag(o_orderkey) over (order by o_orderkey) prev, lead(o_orderkey) over (order by o_orderkey) next from orders order by o_orderkey limit 3

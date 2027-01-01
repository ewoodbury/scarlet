-- DuckDB docs: window last_value
select o_orderkey, last_value(o_orderkey) over (order by o_orderkey) l from orders order by o_orderkey limit 3

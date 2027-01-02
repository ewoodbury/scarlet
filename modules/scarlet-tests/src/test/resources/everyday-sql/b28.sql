-- DuckDB docs: window first_value
select o_orderkey, first_value(o_orderkey) over (order by o_orderkey) f from orders order by o_orderkey limit 3

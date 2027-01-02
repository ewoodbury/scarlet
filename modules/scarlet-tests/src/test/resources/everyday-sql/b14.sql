-- DuckDB docs: COALESCE
select coalesce(o_totalprice, 0) price from orders order by o_orderkey limit 3

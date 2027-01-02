-- DuckDB docs: floor and ceil
select floor(o_totalprice) f, ceil(o_totalprice) c from orders order by o_orderkey limit 3

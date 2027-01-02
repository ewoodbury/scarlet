-- DuckDB docs: abs and round
select abs(-o_orderkey) a, round(o_totalprice) r from orders order by o_orderkey limit 3

-- DuckDB docs: IS NULL
select count(*) c from orders where o_totalprice is null

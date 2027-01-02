-- DuckDB docs: sign
select sign(n_nationkey - 10) s from nation order by n_nationkey limit 3

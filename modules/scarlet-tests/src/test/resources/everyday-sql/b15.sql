-- DuckDB docs: NULLIF
select nullif(n_regionkey, 0) r from nation order by n_nationkey limit 3

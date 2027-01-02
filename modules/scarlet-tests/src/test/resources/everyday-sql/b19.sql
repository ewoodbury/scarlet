-- DuckDB docs: CAST
select cast(n_nationkey as bigint) a, cast(n_name as varchar) b from nation order by n_nationkey limit 3

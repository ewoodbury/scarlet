-- DuckDB docs: fetch first
select n_name from nation order by n_nationkey fetch first 3 rows only

-- DuckDB docs: string concatenation
select n_name || ' (' || n_regionkey || ')' label from nation order by n_nationkey limit 3

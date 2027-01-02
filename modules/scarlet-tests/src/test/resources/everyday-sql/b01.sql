-- DuckDB docs: select with alias and filter
select n_nationkey as key, n_name as name from nation where n_regionkey = 1 order by key

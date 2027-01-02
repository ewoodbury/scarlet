-- DuckDB docs: NOT IN
select n_name from nation where n_regionkey not in (0, 1) order by n_nationkey limit 3

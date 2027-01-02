-- DuckDB docs: IN list
select n_name from nation where n_regionkey in (0, 1, 2) order by n_nationkey limit 3

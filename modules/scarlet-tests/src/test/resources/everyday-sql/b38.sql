-- DuckDB docs: scalar subquery
select n_name from nation where n_regionkey = (select max(n_regionkey) from nation) order by n_nationkey limit 3

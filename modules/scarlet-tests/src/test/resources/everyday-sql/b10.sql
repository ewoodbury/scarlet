-- DuckDB docs: LIKE and ILIKE
select n_name from nation where n_name like 'NATION0%' order by 1 limit 3

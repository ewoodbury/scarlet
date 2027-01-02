-- DuckDB docs: set op with ORDER BY
select n_name from nation union select r_name from region order by 1 limit 3

-- DuckDB docs: EXCEPT
select n_regionkey from nation except select r_regionkey from region order by 1

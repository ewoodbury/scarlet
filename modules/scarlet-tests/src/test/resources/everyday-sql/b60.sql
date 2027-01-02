-- DuckDB docs: UNION
select n_regionkey from nation union select r_regionkey from region order by 1

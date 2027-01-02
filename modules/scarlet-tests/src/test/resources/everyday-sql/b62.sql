-- DuckDB docs: INTERSECT
select n_regionkey from nation intersect select r_regionkey from region order by 1

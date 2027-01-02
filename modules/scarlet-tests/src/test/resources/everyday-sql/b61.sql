-- DuckDB docs: UNION ALL
select n_regionkey from nation union all select r_regionkey from region order by 1

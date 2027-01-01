-- DuckDB docs: HAVING count
select n_regionkey, count(*) c from nation group by n_regionkey having count(*) > 3 order by 1

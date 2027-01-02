-- DuckDB docs: group by two keys
select n_regionkey, n_nationkey % 2 p, count(*) c from nation group by n_regionkey, n_nationkey % 2 order by 1, 2

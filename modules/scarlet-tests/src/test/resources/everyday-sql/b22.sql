-- DuckDB docs: GROUP BY ROLLUP
select n_regionkey, count(*) c from nation group by rollup(n_regionkey) order by 1

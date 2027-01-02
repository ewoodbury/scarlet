-- DuckDB docs: arithmetic
select n_nationkey + 100 a, n_nationkey * 2 b, n_nationkey - 1 c from nation order by n_nationkey limit 3

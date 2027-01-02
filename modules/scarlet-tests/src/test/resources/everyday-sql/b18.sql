-- DuckDB docs: division
select n_nationkey / 2 a, n_nationkey % 2 b from nation order by n_nationkey limit 3

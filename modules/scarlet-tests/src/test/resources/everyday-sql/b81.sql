-- DuckDB docs: parentheses in WHERE
select count(*) c from nation where (n_regionkey = 1 or n_regionkey = 2) and n_nationkey < 10

-- DuckDB docs: logical and/or/not
select count(*) c from nation where n_regionkey = 1 and n_nationkey > 2 or not (n_regionkey = 0)

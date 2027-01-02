-- DuckDB docs: not between
select count(*) c from nation where n_nationkey not between 2 and 4

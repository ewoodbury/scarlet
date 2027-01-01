-- DuckDB docs: between symmetric
select count(*) c from nation where n_nationkey between symmetric 4 and 2

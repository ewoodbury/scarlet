-- DuckDB docs: all comparison
select count(*) c from nation where n_regionkey > all (select 0 from region limit 1)

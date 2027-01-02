-- DuckDB docs: any comparison
select count(*) c from nation where n_regionkey = any (select r_regionkey from region)

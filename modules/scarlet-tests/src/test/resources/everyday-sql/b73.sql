-- DuckDB docs: exists true
select count(*) c from nation where exists (select 1 from region where r_regionkey = nation.n_regionkey)

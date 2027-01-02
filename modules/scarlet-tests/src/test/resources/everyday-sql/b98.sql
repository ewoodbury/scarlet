-- DuckDB docs: contains
select count(*) c from nation where contains(n_name, '01')

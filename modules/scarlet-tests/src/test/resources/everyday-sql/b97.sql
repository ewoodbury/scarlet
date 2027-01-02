-- DuckDB docs: starts_with
select count(*) c from nation where starts_with(n_name, 'NATION')

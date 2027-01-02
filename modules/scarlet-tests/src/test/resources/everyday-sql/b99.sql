-- DuckDB docs: regexp_matches
select count(*) c from nation where regexp_matches(n_name, '^NATION')

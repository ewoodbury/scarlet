-- DuckDB docs: regexp_replace
select regexp_replace(n_name, 'NATION', 'STATE') r from nation order by n_nationkey limit 3

-- DuckDB docs: DISTINCT ON
select distinct on (n_regionkey) n_name from nation order by n_regionkey, n_name

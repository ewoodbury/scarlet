-- DuckDB docs: window rank
select n_name, rank() over (order by n_regionkey) r from nation order by n_regionkey, n_name limit 3

-- DuckDB docs: window partition by
select n_regionkey, n_name, row_number() over (partition by n_regionkey order by n_name) rn from nation order by n_regionkey, rn limit 5

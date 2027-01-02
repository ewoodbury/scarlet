-- DuckDB docs: window row_number
select n_name, row_number() over (order by n_nationkey) rn from nation order by n_nationkey limit 3

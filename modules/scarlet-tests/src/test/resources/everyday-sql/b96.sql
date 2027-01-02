-- DuckDB docs: concat function
select concat(n_name, '-', n_regionkey) c from nation order by n_nationkey limit 3

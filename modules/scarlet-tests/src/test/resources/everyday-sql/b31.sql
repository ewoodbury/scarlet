-- DuckDB docs: inner join
select n_name, r_name from nation join region on n_regionkey = r_regionkey order by n_nationkey limit 3

-- DuckDB docs: left join
select n_name, r_name from nation left join region on n_regionkey = r_regionkey order by n_nationkey limit 3

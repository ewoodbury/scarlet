-- DuckDB docs: nested case
select case when n_regionkey < 2 then case when n_nationkey < 2 then 'a' else 'b' end else 'c' end g from nation order by n_nationkey limit 3

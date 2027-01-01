-- DuckDB docs: CASE with ELSE
select case when n_regionkey = 0 then 'zero' when n_regionkey = 1 then 'one' else 'other' end g from nation order by n_nationkey limit 3

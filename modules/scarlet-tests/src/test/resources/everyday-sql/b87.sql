-- DuckDB docs: case on column
select case n_regionkey when 0 then 'zero' when 1 then 'one' else 'many' end g from nation order by n_nationkey limit 3

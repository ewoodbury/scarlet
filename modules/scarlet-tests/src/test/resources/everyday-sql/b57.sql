-- DuckDB docs: order by nulls last
select amount from events order by amount asc nulls last limit 3

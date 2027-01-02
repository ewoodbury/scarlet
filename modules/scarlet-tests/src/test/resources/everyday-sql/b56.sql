-- DuckDB docs: order by nulls first
select amount from events order by amount asc nulls first limit 3

-- DuckDB docs: date_add
select date_add(o_orderdate, 7, 'day') d from orders order by o_orderkey limit 3

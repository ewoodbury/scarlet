-- DuckDB docs: date_trunc year
select date_trunc('year', o_orderdate) d, count(*) c from orders group by 1 order by 1 limit 3

-- DuckDB docs: date_trunc day
select date_trunc('day', o_orderdate) d, count(*) c from orders group by 1 order by 1 limit 3

-- DuckDB docs: date_trunc week
select date_trunc('week', o_orderdate) d, count(*) c from orders group by 1 order by 1 limit 3

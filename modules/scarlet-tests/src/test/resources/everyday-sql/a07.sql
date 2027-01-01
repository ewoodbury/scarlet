-- blind query a07: date_trunc month
select date_trunc('month', o_orderdate) m, count(*) c from orders group by 1 order by 1 limit 3

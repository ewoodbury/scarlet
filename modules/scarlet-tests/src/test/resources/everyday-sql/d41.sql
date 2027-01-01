-- analyst: month over month orders
select date_trunc('month', o_orderdate) m, count(*) c, lag(count(*)) over (order by date_trunc('month', o_orderdate)) prev from orders group by m order by m

-- analyst: orders per month
select date_trunc('month', o_orderdate) m, count(*) c from orders group by m order by m

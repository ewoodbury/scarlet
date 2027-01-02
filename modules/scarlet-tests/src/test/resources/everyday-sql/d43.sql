-- analyst: distinct customers per month
select date_trunc('month', o_orderdate) m, count(distinct o_custkey) customers from orders group by m order by m

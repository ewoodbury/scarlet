-- analyst: week over week count
select date_trunc('week', o_orderdate) week, count(*) c from orders group by week order by week

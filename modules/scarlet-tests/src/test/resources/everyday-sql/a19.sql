-- blind query a19: group by a rounded expression
select round(o_totalprice / 1000) b, count(*) c from orders group by round(o_totalprice / 1000) order by 1 limit 3

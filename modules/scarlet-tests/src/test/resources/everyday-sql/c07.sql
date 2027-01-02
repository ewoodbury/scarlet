-- Tableau: datepart month
select date_part('month', o_orderdate) m, count(*) c from orders group by m order by m

-- Tableau: extract year from a date
select extract(year from o_orderdate) y, count(*) c from orders group by y order by y

-- blind query a37: group by extract(year)
select extract(year from o_orderdate) y, sum(o_totalprice) s from orders group by extract(year from o_orderdate) order by y

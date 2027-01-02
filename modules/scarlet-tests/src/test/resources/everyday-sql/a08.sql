-- blind query a08: lag of a date
select o_orderkey, lag(o_orderdate) over (order by o_orderkey) d from orders order by o_orderkey limit 3

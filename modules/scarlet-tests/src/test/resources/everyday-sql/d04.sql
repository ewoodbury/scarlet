-- analyst: newest order per customer
select o_custkey, max(o_orderdate) latest from orders group by o_custkey order by o_custkey limit 3

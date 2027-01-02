-- analyst: last order per customer by date
select o_custkey, max(o_orderdate) last_date from orders group by o_custkey order by o_custkey

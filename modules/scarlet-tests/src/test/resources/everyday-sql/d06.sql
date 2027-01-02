-- analyst: running total of spend
select o_orderkey, sum(o_totalprice) over (order by o_orderkey) running_total from orders order by o_orderkey limit 3

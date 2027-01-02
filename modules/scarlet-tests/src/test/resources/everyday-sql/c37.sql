-- jOOQ: select with cast
select cast(o_totalprice as decimal(12, 2)) price from orders order by o_orderkey limit 3

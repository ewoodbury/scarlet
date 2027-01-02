-- jOOQ: explicit columns and order
select o.o_orderkey, o.o_custkey from orders o order by o.o_orderkey limit 3

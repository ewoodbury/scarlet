-- analyst: empty orders group by
select o_custkey, count(*) c from orders_empty group by o_custkey

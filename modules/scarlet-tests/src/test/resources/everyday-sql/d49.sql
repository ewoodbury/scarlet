-- analyst: empty orders aggregate
select count(*) c, sum(o_totalprice) s from orders_empty

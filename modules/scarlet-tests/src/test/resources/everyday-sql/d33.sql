-- analyst: orders in the last quarter of data
select count(*) c from orders where o_orderdate >= (select max(o_orderdate) - interval '3' month from orders)

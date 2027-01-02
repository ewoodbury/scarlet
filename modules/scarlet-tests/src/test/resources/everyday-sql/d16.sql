-- analyst: orders above average
select count(*) c from orders where o_totalprice > (select avg(o_totalprice) from orders)

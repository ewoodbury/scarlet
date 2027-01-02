-- analyst: top customers by spend
select c.c_name, sum(o.o_totalprice) total from customer c join orders o on c.c_custkey = o.o_custkey group by c.c_name order by total desc, c.c_name limit 3

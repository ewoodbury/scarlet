-- analyst: orders per clerk
select o_clerk, count(*) c from orders group by o_clerk order by c desc, o_clerk limit 3

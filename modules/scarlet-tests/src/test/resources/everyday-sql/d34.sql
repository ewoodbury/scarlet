-- analyst: repeat buyers
select count(*) c from (select o_custkey, count(*) c from orders group by o_custkey) t where t.c > 1

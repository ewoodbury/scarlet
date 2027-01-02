-- dbt: join on two keys
select count(*) c from customer c join orders o on c.c_custkey = o.o_custkey

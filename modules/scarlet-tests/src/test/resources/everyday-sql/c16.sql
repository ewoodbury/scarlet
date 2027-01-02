-- Superset: sum with group and sort
select o_custkey, sum(o_totalprice) s from orders group by o_custkey order by s desc limit 3

-- analyst: top 10 percent of spenders
select o_custkey, sum(o_totalprice) total from orders group by o_custkey order by total desc limit 3

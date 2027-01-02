-- analyst: spend share by region
select n.n_regionkey, sum(o.o_totalprice) total from nation n join customer c on n.n_nationkey = c.c_nationkey join orders o on c.c_custkey = o.o_custkey group by n.n_regionkey order by n.n_regionkey

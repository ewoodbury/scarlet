-- Tableau: first and last by partition
select o_orderkey, first_value(o_totalprice) over (partition by o_custkey order by o_orderkey) f from orders order by o_orderkey limit 3

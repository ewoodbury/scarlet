-- Tableau: running total
select o_orderkey, sum(o_totalprice) over (order by o_orderkey rows between unbounded preceding and current row) t from orders order by o_orderkey limit 3

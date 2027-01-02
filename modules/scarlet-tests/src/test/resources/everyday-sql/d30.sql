-- analyst: median order value by priority
select o_shippriority, median(o_totalprice) m from orders group by o_shippriority order by o_shippriority

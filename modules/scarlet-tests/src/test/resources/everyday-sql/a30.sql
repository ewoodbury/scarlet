-- blind query a30: quantile_cont
select quantile_cont(o_totalprice, 0.9) q from orders

-- jOOQ: subquery scalar in select
select n_name, (select count(*) from orders where o_custkey = n_nationkey) c from nation order by n_nationkey limit 3

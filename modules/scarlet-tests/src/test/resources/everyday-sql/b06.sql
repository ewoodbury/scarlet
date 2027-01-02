-- PostgreSQL docs: upper/lower
select upper(n_name) u, lower(n_name) l from nation order by n_nationkey limit 3

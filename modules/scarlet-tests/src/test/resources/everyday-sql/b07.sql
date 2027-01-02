-- PostgreSQL docs: length and substr
select n_name, length(n_name) len, substr(n_name, 1, 3) head from nation order by n_nationkey limit 3

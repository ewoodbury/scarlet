-- blind query a32: ntile
select n_name, ntile(4) over (order by n_name) t from nation order by 1 limit 3

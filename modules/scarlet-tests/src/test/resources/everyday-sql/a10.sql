-- blind query a10: comparison as a boolean column
select n_name, n_regionkey > 2 as b from nation order by n_name limit 3

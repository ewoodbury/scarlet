-- blind query a18: ORDER BY an expression
select n_name from nation order by length(n_name) desc, n_name limit 3

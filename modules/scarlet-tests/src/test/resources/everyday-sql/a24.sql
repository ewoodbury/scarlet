-- blind query a24: count(*) without alias
select n_name, count(*) from nation group by n_name order by count(*) desc, n_name limit 2

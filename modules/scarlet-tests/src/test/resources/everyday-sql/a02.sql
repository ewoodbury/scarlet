-- blind query a02: group by a computed key
select n_nationkey % 5 k, count(*) c from nation group by n_nationkey % 5 order by k

-- blind query a03: group by select alias
select n_nationkey % 5 as k, count(*) c from nation group by k order by k

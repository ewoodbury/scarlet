-- blind query a04: group by ordinal
select n_nationkey % 5 as k, count(*) c from nation group by 1 order by 1

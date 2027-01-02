-- blind query a25: HAVING on a select alias
select n_regionkey, count(*) c from nation group by n_regionkey having c > 4 order by 1

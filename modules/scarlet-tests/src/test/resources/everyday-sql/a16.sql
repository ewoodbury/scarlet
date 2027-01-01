-- blind query a16: CTE then aggregate
with r as (select n_regionkey k, count(*) c from nation group by n_regionkey) select max(c) m from r

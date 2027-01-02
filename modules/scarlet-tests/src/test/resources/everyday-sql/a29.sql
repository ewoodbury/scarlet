-- blind query a29: group by a CASE expression
select case when n_regionkey < 2 then 'lo' else 'hi' end g, count(*) c from nation group by 1 order by 1

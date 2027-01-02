-- blind query a21: split_part
select split_part(o_clerk, '#', 2) s, count(*) c from orders group by 1 order by 1 limit 3

-- blind query a28: sum of a CASE
select sum(case when n_regionkey = 1 then 1 end) s from nation

-- blind query a15: FILTER on an aggregate
select count(*) filter (where n_regionkey = 1) c from nation

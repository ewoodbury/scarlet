-- blind query a01: multiple DISTINCT counts
select count(distinct n_name) a, count(distinct n_regionkey) b from nation

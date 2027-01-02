-- Hibernate: eager fetch join
select n_name, r_name from nation n join region r on n.n_regionkey = r.r_regionkey order by n.n_nationkey limit 3

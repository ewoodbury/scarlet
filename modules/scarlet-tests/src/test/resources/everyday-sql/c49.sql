-- dbt: join and group
select r.r_name, count(*) c from nation n join region r on n.n_regionkey = r.r_regionkey group by r.r_name order by r.r_name

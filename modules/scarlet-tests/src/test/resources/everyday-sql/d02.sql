-- analyst: share of total per region
select n_regionkey, count(*) * 100.0 / (select count(*) from nation) pct from nation group by n_regionkey order by n_regionkey

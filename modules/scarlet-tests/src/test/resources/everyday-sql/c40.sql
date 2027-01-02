-- Superset: distinct rows
select distinct n_regionkey, n_nationkey % 2 p from nation order by 1, 2

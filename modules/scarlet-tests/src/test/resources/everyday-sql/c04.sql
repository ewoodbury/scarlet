-- Superset: nested subquery with outer filter
select * from (select n_name, n_regionkey from nation) t where t.n_regionkey = 1 order by t.n_name limit 3

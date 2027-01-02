-- Spark SQL docs: replace
select replace(n_name, 'NATION', 'STATE') r from nation order by n_nationkey limit 3

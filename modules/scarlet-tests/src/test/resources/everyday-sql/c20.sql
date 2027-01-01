-- Superset: text search
select n_name from nation where n_name ilike '%nation%' order by n_nationkey limit 3

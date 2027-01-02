-- Metabase: aggregate with alias in ORDER BY
select n_regionkey as region, count(*) as total from nation group by region order by total desc, region

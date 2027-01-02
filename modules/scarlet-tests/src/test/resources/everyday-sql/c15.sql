-- Metabase: string match
select n_name from nation where n_name like '%01%' order by n_nationkey limit 3

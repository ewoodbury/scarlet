-- blind query a12: string_agg with ORDER BY
select n_regionkey, string_agg(n_name, ',' order by n_name) s from nation group by n_regionkey order by 1

-- blind query a14: QUALIFY
select n_name from nation qualify row_number() over (partition by n_regionkey order by n_name) = 1 order by 1

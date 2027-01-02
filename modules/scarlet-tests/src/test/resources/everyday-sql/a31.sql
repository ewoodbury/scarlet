-- blind query a31: any_value
select n_regionkey, any_value(n_regionkey) v from nation group by 1 order by 1

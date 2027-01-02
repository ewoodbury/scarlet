-- blind query a05: group by a concatenation
select n_name || '-' k, count(*) c from nation group by n_name || '-' order by k

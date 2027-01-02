-- blind query a11: join on a key
select count(*) c from nation join region on n_regionkey = r_regionkey where r_name ilike 'a%'

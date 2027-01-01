-- analyst: average basket by quantity bucket
select case when l_quantity < 10 then 'small' else 'large' end bucket, avg(l_extendedprice) a from lineitem group by bucket order by bucket

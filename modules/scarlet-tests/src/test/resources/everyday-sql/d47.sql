-- analyst: parts by supply count
select ps_partkey, count(*) c from partsupp group by ps_partkey order by ps_partkey

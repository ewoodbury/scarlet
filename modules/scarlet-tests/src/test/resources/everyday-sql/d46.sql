-- analyst: supplier balance by nation
select s_nationkey, avg(s_acctbal) a from supplier group by s_nationkey order by s_nationkey

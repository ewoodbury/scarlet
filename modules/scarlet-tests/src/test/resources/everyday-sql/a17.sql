-- blind query a17: EXISTS subquery
select count(*) c from nation n where exists (select 1 from supplier s where s.s_nationkey = n.n_nationkey and s.s_acctbal > 9900)

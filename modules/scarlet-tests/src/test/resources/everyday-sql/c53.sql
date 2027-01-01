-- Hibernate: aggregate over join
select avg(s.s_acctbal) a from supplier s join nation n on s.s_nationkey = n.n_nationkey

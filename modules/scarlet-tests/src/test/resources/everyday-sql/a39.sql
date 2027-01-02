-- blind query a39: row tuple IN a subquery
select count(*) c from partsupp where (ps_partkey, ps_suppkey) in (select l_partkey, l_suppkey from lineitem where l_quantity = 50)

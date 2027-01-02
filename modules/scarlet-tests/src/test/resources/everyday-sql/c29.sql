-- jOOQ: tuple comparison
select count(*) c from nation where (n_regionkey, n_nationkey) = (1, 3)

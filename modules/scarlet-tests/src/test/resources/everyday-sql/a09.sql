-- blind query a09: date minus date literal
select o_orderdate - date '1995-01-01' d from orders order by o_orderkey limit 3

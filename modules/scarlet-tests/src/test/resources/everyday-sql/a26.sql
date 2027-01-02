-- blind query a26: BETWEEN on dates
select count(*) c from orders where o_orderdate between '1995-01-01' and '1995-12-31'

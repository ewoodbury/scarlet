-- analyst: same month last year
select count(*) c from orders where o_orderdate >= date '1995-01-01' and o_orderdate < date '1995-02-01'

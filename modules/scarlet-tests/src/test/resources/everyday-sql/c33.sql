-- Tableau: year to date
select count(*) c from orders where o_orderdate >= date '1995-01-01'

-- Tableau: quarter
select date_trunc('quarter', o_orderdate) q, count(*) c from orders group by q order by q

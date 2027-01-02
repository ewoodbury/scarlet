-- analyst: average spend by ship mode
select l_shipmode, avg(l_extendedprice) a from lineitem group by l_shipmode order by l_shipmode

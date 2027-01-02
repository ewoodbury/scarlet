-- blind query a38: conditional sum over lineitem
select l_quantity, sum(case when l_shipmode = 'AIR' then 1 else 0 end) a from lineitem group by l_quantity order by 1

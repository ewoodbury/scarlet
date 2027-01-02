-- analyst: day of week counts
select extract(dow from o_orderdate) dow, count(*) c from orders group by dow order by dow

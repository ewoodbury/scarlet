-- blind query a06: date plus interval on a column
select o_orderkey, o_orderdate + interval '1' day d from orders order by o_orderkey limit 3

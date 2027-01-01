-- DuckDB docs: window running sum
select o_orderkey, o_totalprice, sum(o_totalprice) over (order by o_orderkey) running from orders order by o_orderkey limit 3

-- PostgreSQL docs: extract
select extract(month from o_orderdate) m from orders order by o_orderkey limit 3

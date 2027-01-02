-- DuckDB docs: avg and sum
select avg(o_totalprice) a, sum(o_totalprice) s from orders

-- DuckDB docs: count, sum, avg
select count(*) c, count(n_name) cn, sum(n_regionkey) s, avg(n_regionkey) a from nation

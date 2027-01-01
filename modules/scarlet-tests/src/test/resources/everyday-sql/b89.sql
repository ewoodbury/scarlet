-- DuckDB docs: greatest/least
select greatest(n_regionkey, 2) g, least(n_regionkey, 2) l from nation order by n_nationkey limit 3

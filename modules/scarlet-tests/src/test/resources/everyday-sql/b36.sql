-- DuckDB docs: self join
select count(*) c from nation a join nation b on a.n_regionkey = b.n_regionkey and a.n_nationkey < b.n_nationkey

-- DuckDB docs: subquery in FROM
select * from (select n_regionkey, count(*) c from nation group by n_regionkey) t order by t.n_regionkey

-- DuckDB docs: join with extra condition
select count(*) c from nation n join region r on n.n_regionkey = r.r_regionkey and r.r_name ilike 'a%'

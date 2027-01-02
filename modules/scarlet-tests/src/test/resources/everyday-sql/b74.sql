-- DuckDB docs: in subquery
select count(*) c from nation where n_regionkey in (select r_regionkey from region where r_name ilike 'a%')

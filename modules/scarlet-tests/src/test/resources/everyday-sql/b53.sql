-- DuckDB docs: text is empty
select count(*) c from events where label = ''

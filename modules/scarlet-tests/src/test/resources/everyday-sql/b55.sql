-- DuckDB docs: group by on events
select label, count(*) c from events group by label order by c desc, label

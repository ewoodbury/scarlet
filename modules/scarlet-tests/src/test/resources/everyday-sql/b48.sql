-- DuckDB docs: extract from timestamp
select extract(hour from event_time) h, count(*) c from events group by h order by h limit 3

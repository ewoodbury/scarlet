-- DuckDB docs: date_trunc on timestamp
select date_trunc('hour', event_time) h, count(*) c from events group by h order by h limit 3

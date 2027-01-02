-- Superset: month bucket
select date_trunc('month', event_date) m, count(*) c from events group by m order by m limit 3

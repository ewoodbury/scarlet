-- analyst: large-table group by date
select event_date, sum(amount) s from events group by event_date order by event_date limit 3

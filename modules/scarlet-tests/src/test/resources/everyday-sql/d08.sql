-- analyst: events per day
select event_date, count(*) c from events group by event_date order by event_date limit 3

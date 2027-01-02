-- analyst: events per user per day
select user_id, event_date, count(*) c from events group by user_id, event_date order by user_id, event_date limit 3

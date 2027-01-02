-- analyst: active users per day
select event_date, count(distinct user_id) active from events group by event_date order by event_date limit 3

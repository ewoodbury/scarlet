-- analyst: first event per user by time
select user_id, min(event_time) first_time from events group by user_id order by user_id limit 3

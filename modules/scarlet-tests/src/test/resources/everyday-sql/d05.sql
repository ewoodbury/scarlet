-- analyst: first and last event per user
select user_id, min(event_time) first_seen, max(event_time) last_seen from events group by user_id order by user_id limit 3

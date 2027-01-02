-- Superset: window rank partition
select user_id, event_id, rank() over (partition by user_id order by event_id desc) r from events order by user_id, r limit 5

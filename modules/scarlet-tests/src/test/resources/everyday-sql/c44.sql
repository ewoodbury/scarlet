-- Superset: latest per group
select user_id, max(event_id) m from events group by user_id order by user_id limit 3

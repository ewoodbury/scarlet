-- analyst: newest row for each key
select user_id, max(event_id) latest_id from events group by user_id order by user_id limit 3

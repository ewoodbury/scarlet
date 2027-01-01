-- Superset: average by group
select user_id, avg(amount) a from events group by user_id order by user_id limit 3

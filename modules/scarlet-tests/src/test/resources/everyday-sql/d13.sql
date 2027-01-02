-- analyst: session count per user
select user_id, count(*) c from events group by user_id order by c desc, user_id limit 3

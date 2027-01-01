-- analyst: large-table top user
select user_id, count(*) c from events group by user_id order by c desc, user_id limit 1

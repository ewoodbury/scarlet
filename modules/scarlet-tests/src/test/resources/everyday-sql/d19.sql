-- analyst: churn proxy: users seen only once
select count(*) c from (select user_id, count(*) c from events group by user_id) t where t.c = 1

-- analyst: returning users
select count(distinct user_id) c from (select user_id, count(distinct event_date) dcount from events group by user_id) t where t.dcount > 1

-- analyst: funnel step counts
select label, count(distinct user_id) users from events group by label order by users desc, label

-- Metabase: count distinct with filter
select count(distinct user_id) c from events where flag

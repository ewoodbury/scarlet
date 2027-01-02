-- analyst: users with a buy event
select count(distinct user_id) c from events where label = 'buy'

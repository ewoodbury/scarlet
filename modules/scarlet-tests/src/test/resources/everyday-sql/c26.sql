-- dbt: window with partition and frame
select event_id, avg(amount) over (partition by user_id order by event_id rows between 1 preceding and 1 following) a from events order by event_id limit 3

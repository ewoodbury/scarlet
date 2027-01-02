-- Superset: date diff in days
select date_diff('day', date '2020-01-01', event_date) d from events order by event_id limit 3

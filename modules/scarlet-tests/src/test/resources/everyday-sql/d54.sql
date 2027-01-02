-- analyst: large-table window rank
select event_id, rank() over (order by amount desc) r from events order by event_id limit 3

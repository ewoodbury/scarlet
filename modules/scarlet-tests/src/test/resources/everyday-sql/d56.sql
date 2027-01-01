-- analyst: large-table self join on the key
select count(*) c from events a join events b on a.event_id = b.event_id

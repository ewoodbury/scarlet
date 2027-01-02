-- analyst: hour of day counts
select extract(hour from event_time) h, count(*) c from events group by h order by h

-- analyst: rolling 3-day spend
select event_date, sum(amount) over (order by event_date rows between 2 preceding and current row) rolling from events group by event_date order by event_date limit 3

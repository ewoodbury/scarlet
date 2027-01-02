-- Metabase: date between
select count(*) c from events where event_date between date '2020-01-01' and date '2030-01-01'

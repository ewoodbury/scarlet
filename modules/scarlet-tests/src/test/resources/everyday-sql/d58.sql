-- analyst: large-table date range
select count(*) c from events where event_date >= date '2020-01-01' and event_date < date '2020-01-15'

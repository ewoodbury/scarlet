-- DuckDB docs: abs on double
select abs(amount - 50.0) a from events where amount is not null order by event_id limit 3

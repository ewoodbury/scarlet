-- DuckDB docs: doubles
select amount, amount * 2 a, amount + 1.5 b from events where amount is not null order by event_id limit 3

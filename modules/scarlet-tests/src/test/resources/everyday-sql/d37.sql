-- analyst: share of flagged events
select 100.0 * count(*) filter (where flag) / count(*) pct from events

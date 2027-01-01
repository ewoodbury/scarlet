-- Superset: percentile
select quantile_cont(amount, 0.5) q from events

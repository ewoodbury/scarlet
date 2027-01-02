-- Superset: median by group
select label, median(amount) m from events group by label order by label

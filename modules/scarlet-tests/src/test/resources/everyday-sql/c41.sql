-- Tableau: sum of a CASE
select sum(case when flag then 1 else 0 end) s from events

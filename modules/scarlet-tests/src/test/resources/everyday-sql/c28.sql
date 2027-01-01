-- Superset: top N by count
select label, count(*) c from events group by label order by c desc, label limit 2

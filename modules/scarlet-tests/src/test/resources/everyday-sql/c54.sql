-- Metabase: text upper
select upper(label) u, count(*) c from events group by u order by u

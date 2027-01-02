-- analyst: large-table average by label
select label, avg(amount) a from events group by label order by label

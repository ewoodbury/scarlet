-- analyst: cumulative share
select label, sum(amount) total, sum(sum(amount)) over (order by label) cumulative from events group by label order by label

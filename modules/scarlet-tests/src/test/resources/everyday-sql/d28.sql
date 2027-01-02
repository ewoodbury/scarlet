-- analyst: top labels by total amount
select label, sum(amount) total from events group by label order by total desc, label

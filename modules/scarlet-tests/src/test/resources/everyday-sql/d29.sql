-- analyst: users by flag mix
select flag, count(*) c from events group by flag order by flag

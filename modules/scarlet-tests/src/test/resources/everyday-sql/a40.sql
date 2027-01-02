-- blind query a40: VALUES list as a table
select * from (values (1, 'a'), (2, 'b')) t(x, y) order by x

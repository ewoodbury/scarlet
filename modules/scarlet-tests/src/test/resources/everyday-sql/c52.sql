-- jOOQ: in with subquery
select n_name from nation where n_regionkey in (select r_regionkey from region where r_regionkey > 0) order by n_nationkey limit 3

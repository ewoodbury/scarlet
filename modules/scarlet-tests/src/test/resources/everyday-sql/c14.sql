-- Hibernate: criteria-style IN
select c_name from customer where c_nationkey in (0, 3, 6) order by c_custkey limit 3

-- dbt: left join with coalesce
select coalesce(r.r_name, 'none') rn from nation n left join region r on n.n_regionkey = r.r_regionkey order by n.n_nationkey limit 3

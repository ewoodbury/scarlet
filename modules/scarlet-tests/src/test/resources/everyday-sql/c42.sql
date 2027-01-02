-- dbt: union of two CTEs
with a as (select n_regionkey k from nation), b as (select r_regionkey k from region) select k from a union select k from b order by k

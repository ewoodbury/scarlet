-- Metabase: case bucket
select case when n_regionkey < 2 then 'low' else 'high' end bucket, count(*) c from nation group by bucket order by bucket

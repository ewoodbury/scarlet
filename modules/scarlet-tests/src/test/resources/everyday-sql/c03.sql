-- Metabase: quoted names and aliases for everything
select "n_name" as "Name", "n_regionkey" as "Region" from "nation" order by "n_nationkey" limit 3

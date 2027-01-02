-- Metabase: percent via division
select count(*) * 100.0 / (select count(*) from nation) pct from nation where n_regionkey = 1

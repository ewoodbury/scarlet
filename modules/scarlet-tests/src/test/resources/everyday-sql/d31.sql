-- analyst: percent of orders with null total
select 100.0 * count(*) filter (where o_totalprice is null) / count(*) pct from orders

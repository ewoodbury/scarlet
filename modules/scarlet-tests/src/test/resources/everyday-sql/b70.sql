-- DuckDB docs: string_agg plain
select string_agg(n_name, ',') s from nation

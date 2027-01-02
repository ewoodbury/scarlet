-- DuckDB docs: length on text column
select n_comment, length(n_comment) len from nation order by n_nationkey limit 3

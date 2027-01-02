# Supported SQL

Scarlet runs one statement at a time over in-memory tables, Parquet, CSV, NDJSON,
and JDBC sources. This page lists the SQL it runs, grouped by clause. Every
example below is run against DuckDB by
`TestSupportedSql1214`; examples under "Refused" are refused with the error shown.
For the full reference, see [SQL-REFERENCE.md](SQL-REFERENCE.md).

The examples use two tables: `t(id, k, v, s)` with rows
`(1, 1, 10, 'a'), (2, 1, 20, 'b'), (3, 2, 30, 'c'), (4, 2, 40, 'd'), (5, 3, 50, 'e'), (6, 3, 60, 'f')`,
and `u(id, k, v)` with rows `(2, 1, 20), (3, 3, 30), (7, 1, 70)`.

## Select lists

Columns, expressions, and aliases in the select list:

```sql
select id, v from t
select id, v + 1 as w from t
select distinct k from t order by k
```

## FROM and joins

Inner, left, right, and full joins on equal columns:

```sql
select t.id, u.v from t join u on t.id = u.id order by t.id
select t.id, u.v from t left join u on t.id = u.id order by t.id
select t.v, u.id from t right join u on t.id = u.id order by u.id
select t.id as tid, u.id as uid from t full join u on t.id = u.id order by tid, uid
select t.id, u.v from t join u on true order by t.id, u.v
```

A key can be several columns, and an inner join takes any other condition beside it:

```sql
select t.id, u.v from t join u on t.id = u.id and t.v = u.v order by t.id
select t.id, u.v from t join u on t.k = u.k and t.v < u.v order by t.id, u.v
```

An inner join needs no equality. Each row then meets every row of the other table, so keep one side
small:

```sql
select t.id, u.v from t cross join u order by t.id, u.v
select t.id, u.v from t join u on t.v < u.v order by t.id, u.v
```

## WHERE and expressions

Comparisons, `BETWEEN`, `IN`, `IS NULL`, `NOT`, and arithmetic:

```sql
select id from t where v >= 30
select id from t where v between 20 and 40
select id from t where k in (1, 3)
select id from t where s = 'c'
select id from t where v is null
select id from t where v is not null
select id from t where not (v < 30)
select id from t where v / 10 > 2
select id, v // 10 as tens from t
select id from t where true order by id
select id from t where false order by id
select id from t where true and v > 30 order by id
select id from t where false or v < 20 order by id
select id from t where 1 = 1 and v > 30 order by id
```

`/` is always a double, as in DuckDB and Spark: `7 / 2` is `3.5`, for whole numbers and for
decimals. Postgres, Trino and DataFusion give `3` for whole numbers. Use `//` for that; it drops
the fraction, takes whole numbers only, and can be a group key. Dividing by zero gives an infinity
or `NaN` with `/` and fails with `//` and `%`. To keep a decimal, cast the quotient.

`WHERE`, `ON`, and `HAVING` accept `true`, `false`, and `NULL`, alone or inside `AND`, `OR`, and
`NOT`. `NULL` never matches; `WHERE 1 = 1 AND ...` is the same as `WHERE true AND ...`.

## GROUP BY and HAVING

Group by one or more keys, then aggregate and filter on the aggregates. A grouped select need
not list its keys: an aggregate alone answers for each group.

```sql
select k, count(*) as n from t group by k order by k
select k, sum(v) as total from t group by k order by k
select k, count(*) as n from t group by k having count(*) > 1 order by k
select k, count(*) as n from t group by k having true order by k
select sum(v) from t group by k order by 1
```

## Aggregates

Without `GROUP BY`, one row aggregates the whole table:

```sql
select sum(v), min(v), max(v), avg(v) from t
select k, stddev_samp(v), var_pop(v) from t group by k order by k
select stddev(v) / avg(v), variance(v) from t
```

## Set operations

`UNION`, `UNION ALL`, `INTERSECT`, and `EXCEPT` over two selects:

```sql
select id from t union select id from u order by 1
select id from t union all select id from u order by 1
select id from t intersect select id from u order by 1
select id from t except select id from u order by 1
```

## Subqueries and CTEs

`IN` subqueries, scalar subqueries, `EXISTS`, derived tables, and common table
expressions:

```sql
select id from t where id in (select id from u)
select id, v from t where v > (select avg(v) from t)
select id from t where exists (select 1 from u where u.id = t.id)
select id from t where v > 30 or exists (select 1 from u where u.id = t.id)
select * from (select id, k from t) d where d.k > 1
with c as (select id, k from t) select id from c where k > 1
```

## Windows

Rank and row-number windows ordered by a key:

```sql
select id, rank() over (order by v) as r from t
select id, row_number() over (order by v) as r from t
```

## ORDER BY and LIMIT

Order by a column or any scalar expression, with `LIMIT` and `OFFSET`. `NULLS LAST`
is the default null placement for both directions. `NULLS FIRST` puts nulls before
present values:

```sql
select id from t order by v desc limit 2
select id from t order by v desc nulls last limit 2
select id from t order by v nulls first
select id from t order by id offset 2 limit 2
select id from t order by length(s), id
select id, v as w from t order by w % 7, id
select k, count(*) as n from t group by k order by n + 1, k
select k, max(s) as ms from t group by k order by length(ms), k
```

The sort expression may read selected columns, columns the select list drops,
select aliases, group keys, and aggregates. A computed sort column is hidden from
the result.

## Nested columns

A query reads inside the struct, list, and map columns of a Parquet file. A
struct field is read by name with `s.a` or `s['a']`, at any depth. A list is
read by a 1-based index with `l[1]`; the last element is `l[-1]`, and an index
outside the list gives null. A map value is read with `m['k']`, or null when
the map has no such key. `len` and `array_length` count the elements of a
list, `cardinality` counts the elements of a list or the entries of a map, and
`list_contains` tests whether a list holds a value. These reads work in the
select list, `WHERE`, `ON`, `GROUP BY`, `HAVING`, `ORDER BY`, windows, and
subqueries.

`unnest(l)` gives one row for each element of a list. In `FROM` it stands
after the table it reads, after a comma, `CROSS JOIN`, or `JOIN ... ON`, with
or without `LATERAL`; a row whose list is null or empty is dropped. In the
select list it opens the rows that `WHERE` left, and with `GROUP BY` it has to
be a key.

A list value can also be built in SQL, cast from text, cast to text, and cast
between element types. Elements share one type: `NULL` takes its sibling's
type, numeric types promote, and nested lists unify recursively. A list result
prints as DuckDB prints it, with quoted strings when needed and `NULL` for a
missing element.

```sql
select id, [id, id + 1] as pair from t order by id limit 2
select id, list_value(id, null, id + 1) as with_null from t order by id limit 2
select '[1, 2, 3]'::INT[] as parsed, [1, 2, 3]::VARCHAR as printed from t limit 2
select ['a,b', 'x"y']::VARCHAR as quoted, [[1, 2], [3]]::VARCHAR as nested from t limit 2
```

A whole struct, list, or map cannot be compared, grouped by, sorted, put under
`DISTINCT`, or used as a join key; a list slice such as `l[1:2]` is refused, as
are fixed-size array types such as `INT[2]`. `unnest` of a map,
`WITH ORDINALITY`, `unnest` as the first table of `FROM`, and `unnest` inside
another expression or beside a window function are refused. See the "Structs,
lists, and maps" section of [SQL-REFERENCE.md](SQL-REFERENCE.md) for the full
list.

## Literals and casts

Integer, string, and date literals, and `CAST` to another type:

```sql
select cast(v as bigint) from t limit 2
select cast('2024-01-15' as date) from t limit 1
```

A date plus or minus a whole number is a date, and a date minus a date is a number of days:

```sql
select id, date '2024-01-15' + v as due from t
select id, date '2024-03-01' - date '2024-01-15' as days from t
```

`CASE` picks a value by condition:

```sql
select case when v >= 40 then 'big' else 'small' end from t
```

## In-memory tables and views

An engine owns a session catalog of in-memory tables and views. `engine.sql(statement, Map.empty)`
creates, fills, queries, replaces and drops them; `Sql.run` stays stateless and refuses table and
view statements by name. Temporary tables and views shadow a same-named main relation until
dropped.

```text
create table t (a integer not null, b varchar default 'd')
insert into t values (1, 'x'), (2, 'y')
insert into t (a) values (3)
create table u as select a as x from t
create or replace table u as select x + 1 as x from u
create view v (x) as select a from t where a > 1
create or replace view v as select a + 1 as x from t
select x from v order by x
drop view v
drop table u
```

A view stores its query definition, not rows. Reading it binds the definition again in its own
scope over the current catalog, so it sees later inserts and a `SELECT *` view sees the base
table's current columns. A view over a dropped table fails until the table returns; replacing a
table with a view (or the reverse) is an error, and `DROP VIEW` names a table as the wrong kind
(and `DROP TABLE` a view). Direct and indirect view cycles fail with a recursion error when read.
`CREATE VIEW IF NOT EXISTS` is accepted and leaves an existing relation untouched.
`CREATE [OR REPLACE] [TEMP|TEMPORARY] VIEW [IF NOT EXISTS] v [(col, ...)] AS SELECT ...` and
`DROP VIEW [IF EXISTS] v [CASCADE|RESTRICT]` are supported. An alias column list may rename a
prefix or all columns, and repeated output names become `_1`, `_2` suffixes. Materialized,
recursive, secure and options views (`WITH (...)`) are refused by name, as are `INSERT`, `UPDATE`
and `DELETE` against a view.

Column constraints other than `NULL`, `NOT NULL` and a constant `DEFAULT` (including `PRIMARY KEY`),
sized types such as `VARCHAR(10)`, and table options are refused by name.

## Refused

These shapes are refused with a named error rather than silently answered:

```sql
select t.id from t left join u on t.id = u.id and t.v < u.v
```

A condition in the `ON` of an outer join that names both sides, other than equal columns, is
refused: `JOIN is not supported`. An inner join takes it.

List elements of different families, a fixed-size array cast, and a whole-list compare are
refused by name:

```sql
select [1, 'a'] from t limit 1
select [1, 2]::INT[2] from t limit 1
select [1, 2] = [1, 2] from t limit 1
```


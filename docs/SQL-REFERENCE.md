# Scarlet SQL reference

What the SQL surface accepts today: the `Sql.run` and `Sql.explain` entry points, the closed
statement set they convert, the literals and null rules the converter implements, and the
refusals it raises. Every claim cites the code on `origin/main`; docs only, this document adds
no dialect. Citations without a module prefix are relative to
`modules/scarlet-sql/src/main/scala/com/ewoodbury/scarlet/sql/`.

The parser is JSQLParser behind `SqlSubstring.parse` (`SqlConvert.scala:82-86`,
`SqlSubstring.scala:37-43`): a statement it cannot parse carries the parser's own message, except
`substring(s FOR n)` without `FROM`, which refuses with `Function is not supported`
(`SqlSubstring.scala:40-42`). The converter is a closed set: anything it does not bind throws a classified
`IllegalArgumentException` naming the node (`SqlConvert.scala:727-728`).

One call takes one statement. A trailing semicolon is accepted, and text after it is
`more than one statement is not supported` (`SqlParse.scala`). A clause the parser accepts and the
converter does not read, such as `SELECT INTO` or `FOR UPDATE`, is refused by name, not dropped
(`SqlClauses.scala`). A parse over the parser's time limit is
`the statement did not parse within <n> ms`.

## Entry points

The entry points live in `Sql.scala`
(`modules/scarlet-sql/src/main/scala/com/ewoodbury/scarlet/sql/Sql.scala`) and in
`PreparedQuery.scala` for a parsed statement:

| Entry | What it does | Source |
| --- | --- | --- |
| `Sql.prepare(statement)` | Parses once; later `PreparedQuery.run` calls bind parameters without parsing again (`Sql.scala:47`) | `Sql.scala:47` |
| `Sql.run(statement, tables)` | Converts one statement; binds the plan (`Sql.scala:51-54`) | `Sql.scala:51` |
| `Sql.run(statement, tables, params, options)` | Same, with binding and any scalar aggregate computed under per-query `QueryOptions`; the returned rows retain them (`Sql.scala:65-85`) | `Sql.scala:65` |
| `Sql.explain(statement, tables)` | The stable plan description; runs no action (`Sql.scala:87-94`) | `Sql.scala:87` |
| `Sql.explain(statement, tables, params)` | Same, with `?` bound the same way `run` binds them (`Sql.scala:96-102`) | `Sql.scala:96` |
| `PreparedQuery.run(tables, params, options)` | A prepared statement's `run` (`PreparedQuery.scala:45-52`) | `PreparedQuery.scala:45` |

## Parameters

`Sql.run` and `Sql.explain` accept a `Seq[SqlParam]` (`SqlParam.scala`). Each `?` is a JSQLParser
placeholder, and `?1` is that fixed index. The list length must equal the number of placeholders,
and those indexes must be `1` through that length once each. A mismatch is a user error,
`parameter count must be N, found M`.

A bound value is data. It is not parsed as SQL. Beside a column it converts to that column's
kind the same way a literal does: null, int, long, float32, float64, bool, string, decimal, date,
timestamp, time, binary, and uuid. Equality with a null parameter keeps no row. A null parameter
with no column to take a kind from is a user error. `Sql.explain` binds the same list, so the
plan shows those values.

Java hosts pass a `java.util.List` to `com.ewoodbury.scarlet.javaapi.sql.Sql.run` and `explain`
(`javaapi/sql/Sql.scala`). The list accepts null, boxed numbers, booleans, strings, `byte[]`,
`java.util.UUID`, `java.time.LocalDate`, `LocalTime`, `LocalDateTime`, `Instant`, and an integral
`java.math.BigDecimal`.

Every entry first requires a non-empty statement: `if statement.isEmpty then throw
ScarletFailure.user("requirement failed: sql must not be empty")` (`Sql.scala:51-53`, `:70-72`,
`:87-89`).

The result is `QueryResult` (`Sql.scala:15-16`):

- `QueryResult.Value(result: Option[Long], rows: Dataset[Row])` — a scalar aggregate. The value
  is computed while the statement converts, so a scalar statement runs its fold at `Sql.run`
  time, not at a later action (`SqlConvert.scala:234-265`). `None` is SQL NULL. The attached
  rows are the rows the aggregate read.
- `QueryResult.Rows(rows: Dataset[Row])` — the converted row collection; later actions run
  whenever the caller runs them.

Both shapes pass through `SqlBind` (`SqlBind.scala:29-38`), which re-attaches the relational plan
and, when `ScarletConf.optimize` is on, simplifies it (`SqlBind.scala:20-27`).

`Sql` has no engine overload. A host runs a statement under an engine by wrapping the call in
`engine.scoped(...)` (`ScarletEngine.scala:99-104`), which binds the engine's conf and runtime
without touching the process globals. A `Rows` result from such a run is a plain collection; its
later action runs through the static facade unless the caller runs it under `engine.scoped` or an
engine action such as `engine.collect(rows)`.

The options overload binds under `QueryOptions.using(options)` (`Sql.scala:80`;
`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/QueryOptions.scala:113`): a scalar
aggregate it computes sees the memory limit, spill caps, timeout, and cancellation token.
The returned row result retains the options: its later no-options actions —
`collect()`, `count()`, `collectMeasured()`, `countMeasured()`, and the other actions on that
collection — run under the same options unless the action carries its own, which override
(`Sql.scala:80-85`; the actions consult the attachment in
`modules/scarlet-api/src/main/scala/com/ewoodbury/scarlet/api/internal/DatasetActions.scala:22-25`).
Retention follows the plan instance: a later transformation returns a new collection over a new
plan and does not retain, and `explain` runs nothing, so options never change it
(`Sql.scala:60-63`).
`QueryOptions` fields are `memoryLimitBytes`,
`spillMaxFiles`, `spillMaxBytes`, `timeout`, and `cancellation`
(`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/QueryOptions.scala:29-45`).

## Statement matrix

Each shape below is either bound or refused, with the converter that decides. "Refused" means the
conversion throws a classified `IllegalArgumentException` before any action runs.

| Shape | Status | Deciding code |
| --- | --- | --- |
| `SELECT` projection: columns, aliases, expressions, bare `*` | supported | `SqlConvert.scala:131-145`, `:196-207`, output names `:633-636` |
| `SELECT *` with `EXCEPT`/`REPLACE` lists | refused | a non-plain star is not a bare star (`SqlConvert.scala:204-207`), so the item falls to `SqlExpr.side`, which names the node (`SqlExpr.scala:62`) |
| `FROM` one registered table | supported | `SqlConvert.scala:706-725` |
| Table alias (`FROM orders o`) | supported; the alias becomes the input's qualifier | `SqlConvert.scala:687-703`, `SqlFrom.scala:28-29` |
| Alias column list (`AS o(a, b)`) | refused | `SqlConvert.scala:693-697` |
| Inner equi-join (`JOIN ... ON a = b`) | supported | `SqlFrom.scala:148-159`, `:211-254` |
| `LEFT [OUTER]` equi-join | supported; unmatched left rows survive | `SqlFrom.scala:230-234` |
| `RIGHT [OUTER]`/`FULL [OUTER]` equi-join | supported; unmatched rows of that side, or of both, survive | `SqlOuterJoin.scala` |
| `CROSS JOIN`, and an inner join `ON` a condition without an equality | supported: every pair of rows is tested | `SqlFrom.scala` |
| `SEMI`/`NATURAL`/`APPLY` join | refused | `SqlFrom.scala` |
| Comma join (`FROM a, b`) | supported; a where equality is the key and is not applied again | `SqlFrom.scala:161-209`, `:42-45` |
| `ON` with two or more equalities | supported; the columns are one key together | `JoinKey.scala` |
| Join key of any kind but int, long, decimal, date, timestamp, time, text, binary, or uuid | refused | `SqlFrom.scala:226-229`, `:418-422` |
| `WHERE` comparisons, `AND`, `OR`, `NOT` | supported | `SqlPred.scala:21-30`, `:56-81` |
| `LIKE`/`NOT LIKE`, `ILIKE` | supported (`%` and `_`); `ESCAPE` and binary `LIKE` refused | `SqlPred.scala:70-72`, `:83-113` |
| `IN` literal list | supported | `SqlIn.scala:79-104`, `:178-200` |
| `NOT IN` literal list | refused | `SqlIn.scala:192-193` |
| `IN (SELECT one key ...)` | supported, uncorrelated or equality-correlated | `SqlIn.scala:189-191`, `SqlSubquery.scala:30-44` |
| `(a, b) IN ((1, 2), ...)` or `IN (SELECT x, y ...)` | supported (exactly two keys) | `SqlIn.scala:87-104`, `SqlSubquery.scala:46-64` |
| `NOT IN (SELECT ...)` | supported with the null rules below | `SqlSubquery.scala:302-326` |
| `BETWEEN` / `NOT BETWEEN` | supported | `SqlBetween.scala:30-38`, `:69-75` |
| `IS NULL` / `IS NOT NULL` | supported | `SqlPred.scala:75-77`, `:233-241` |
| `EXISTS` / `NOT EXISTS` | supported: no outer column, any number of equalities with outer columns, or one equality and one `<>` | `SqlPred.scala:29`, `:50`, `SqlFrom.scala:429-483`, `SqlExists.scala:31-54` |
| Scalar subquery beside a comparison | supported: the value it returns, uncorrelated | `SqlPred.scala:164-178`, `SqlScalar.scala:26-51` |
| Scalar subquery in a projection | supported; zero rows are null | `SqlExpr.scala:54-59`, `SqlScalar.scala:32-35`, `:87-98` |
| Equality-correlated scalar subquery | supported: grouped and joined back | `SqlCorrelate.scala:21-50`, `:134-166` |
| Correlated `sum`/`min`/`max`/`avg` in `WHERE` | supported: one or two outer keys, optional numeric coefficient | `MinMatch.scala:31-67` |
| A subquery nested inside a subquery | refused | `SqlSubquery.scala:27`, `SqlFrom.scala:467-468`, `MinMatch.scala:143-144` |
| `GROUP BY` | supported: columns, 1-based select ordinals, one select alias, arithmetic on ints, date or timestamp literals, a searched case, `extract`, `date_trunc`, the host `regexp_replace`, constants | `SqlConvert.scala:120-129`, `:396-510`, `SqlGroupAlias.scala:18-24` |
| `HAVING` | supported with `GROUP BY`; refused without it | `SqlConvert.scala:123`, `SqlGroup.scala:616-658`, `:738-774`, `:830-847`, `:918-932` |
| `count(*)`, `count(col)`, `count(DISTINCT col)`, `sum`, `min`, `max`, `avg` | supported | `SqlConvert.scala:350-375` |
| `SELECT DISTINCT` | supported | `SqlFinish.scala:34-39` |
| `DISTINCT ON` | refused | `SqlFinish.scala:55-56` |
| `ORDER BY` | supported: output column, alias, a listed aggregate, a bare 1-based position, or a computed expression dropped after the sort | `SqlFinish.scala:65-131` |
| `NULLS FIRST`/`NULLS LAST` | refused | `SqlFinish.scala:87-88` |
| `LIMIT n`, `OFFSET m`, `LIMIT n OFFSET m`, `FETCH FIRST/NEXT n ROW[S] ONLY` | supported | `SqlFinish.scala:204-223`, `:225-235` |
| `LIMIT ALL` / `LIMIT NULL` | no cap, matching DuckDB and Postgres | `SqlFinish.scala:237-241` |
| `TOP n` | refused | `SqlConvert.scala:113` |
| `UNION ALL`, `UNION`, `INTERSECT [ALL]`, `EXCEPT [ALL]` | supported | `SqlUnion.scala:27-69` |
| `WITH` (non-recursive), later items may use earlier ones | supported | `SqlWith.scala:18-36` |
| `WITH RECURSIVE`, one name, `UNION ALL` only | supported | `SqlRecursive.scala:21-49` |
| Derived table (parenthesized `FROM`, alias required) | supported | `SqlDerived.scala:20-40` |
| `LATERAL` subquery in `FROM` | supported: one equality to the outer row | `SqlLateral.scala:25-44` |
| Window functions (list below) | supported | `SqlWindow.scala:53-99` |
| Searched and simple `CASE` | supported; `ELSE` required | `SqlCase.scala:20-41` |
| `CAST` to the listed targets | supported | `SqlCast.scala:32-64`, `:74-94` |
| The scalar functions in the catalog below | supported | the cited binder |
| Arithmetic `+`, `-`, `*`, `/` | supported | `SqlExpr.scala:40-45` |
| String concatenation `||` | supported | `SqlExpr.scala:46`, `SqlString.scala:104-115` |
| Boolean literals `TRUE`/`FALSE` | refused: no binder claims them | `SqlExpr.scala:31-62` has no `BooleanValue` case; the node is named |

## SELECT shape

A conversion runs in order: bind `WITH` items, read `FROM` and joins, apply `WHERE`, collect
window definitions, group, then finish with order, project, limit (`SqlConvert.scala:106-129`).

- **Projection.** Each select item is placed left to right; an alias names the output column, and
  an unaliased expression keeps its source column's name or a generated `e<n>` name
  (`SqlConvert.scala:633-636`, `:735-746`). A bare `*` projects the frame's schema as-is
  (`SqlConvert.scala:138`, `:196-207`).
- **Aggregates without a group.** A lone `count(*)`, `count(col)`, or `count(DISTINCT col)` of an
  int, long, string, date, or timestamp column computes one `Long` and returns `QueryResult.Value`
  (`SqlConvert.scala:234-265`). A lone `sum`, `min`, or `max` of an int or long column also
  computes one `Long` (`SqlConvert.scala:267-291`); a float, string, or temporal source is refused
  there (`sum of <kind> is not supported`, `min of <kind> is not supported`). A lone `avg`, and a
  `sum`/`min`/`max` or `count(DISTINCT ...)` whose argument is a decimal column, becomes one global
  group row instead (`SqlConvert.scala:159-166`, `:185-187`): a decimal sum, min, or max is a
  decimal cell, null when no value was present; an average of no present value is null; a decimal
  distinct is a count. Several aggregates with no `GROUP BY` are refused: `several aggregates need
  a group` (`SqlConvert.scala:175-176`); an ungrouped `avg` in a multi-item select hits the same
  message, and the scalar fold guards it with `avg needs a group` (`SqlConvert.scala:237-238`).
- **Distinct.** `SELECT DISTINCT` projects first, keeps the first copy of each projected row, then
  orders, then limits (`SqlFinish.scala:34-39`). `DISTINCT ON` names the node (`SqlFinish.scala:55-56`).
- **Order.** `ORDER BY` sees columns the select list drops; a bare integer is a 1-based select-list
  position; an expression that is not a column, alias, or listed aggregate is computed on the input
  and dropped by the later project (`SqlFinish.scala:14-19`, `:95-131`). Sortable kinds are Int32,
  Int64, Float64, Utf8, Decimal, Date, and Timestamp (`SqlFinish.scala:133-137`). One or two keys
  with an int, long, date, or timestamp key use the classic sort; three or more keys, or a float or
  decimal key, use the wide sort list (`SqlFinish.scala:167-188`). A tie keeps input order, and a
  second key may descend (`SqlFinish.scala:21-22`).
- **Limit.** `FETCH FIRST/NEXT n ROW[S] ONLY` is a limit; `WITH TIES` is refused; `FETCH` together
  with `LIMIT` is refused (`SqlFinish.scala:208`, `:217-223`). A negative count is
  `limit must not be negative`, a negative offset `offset must not be negative`, and a count above
  `Int.MaxValue` names the node (`SqlFinish.scala:243-261`). `LIMIT` with a `BY` list names the
  node (`SqlFinish.scala:243-245`).

## FROM and joins

Joins form a left-deep chain in the written order; each inner join drops its right key column, so
earlier columns keep their ordinals, and a later reference to a dropped right key reads the
surviving left key (`SqlFrom.scala:16-31`, `:235-244`, `:861-877`). A left outer join
keeps both keys apart: the right key is null on an unmatched row, and the join carries a second
copy of it when the statement names it or selects `*` (`SqlReads.scala`).

- The `ON` equalities between the two sides are the join key. Another conjunct that names one side
  filters that side before the join, and one that names both filters the rows of an inner join; an
  outer join refuses it with `JOIN is not supported`. A conjunct naming neither side is
  `Join is not supported` (`SqlFrom.scala:304-305`); a left-side conjunct on an outer join is
  `a left join filter must name the right side` (`SqlFrom.scala:300-301`).
- Both keys must be an int, a long, a decimal, a date, a timestamp, a time, a
  text, a binary, or a uuid: `a join key must be an int, ...` (`SqlFrom.scala:226-229`, `:418-422`).
- A comma join consumes one where-clause equality and does not apply it again; a comma table with
  no equality waits, and a later comma table that does connect joins first (`SqlFrom.scala:27`,
  `:161-209`). One that nothing connects is paired with every row, as by `CROSS JOIN`. An `OR` whose every arm holds the same comma equality joins on it
  (`SqlFrom.scala:30-31`, `:528-544`).
- Joining the same table name twice is `table <name> is already joined` (`SqlFrom.scala:155-156`).
- Each input keeps its own columns, and its alias, or its table name, is the qualifier; an
  unqualified name that two inputs have is `column <name> is on both sides of the join`
  (`SqlFrom.scala:836-859`, `:873-876`). A repeated output name takes the next free `name2`,
  `name3`.

## WHERE and predicates

`SqlPred` binds a predicate to a filter or a boolean compute (`SqlPred.scala:19-30`):

- Comparisons `=`, `<>`, `>`, `>=`, `<`, `<=` with a typed literal, an uncorrelated scalar, or an
  equality-correlated scalar on one side (`SqlPred.scala:56-81`, `:134-178`). A string beside a
  string column stays text, including a date-shaped literal (`SqlPred.scala:253-268`). A date or
  timestamp literal beside a Date or Timestamp column stays in that kind (`SqlPred.scala:284-298`).
- `AND` filters twice; `OR` and `NOT` build a boolean column and filter on `= true`
  (`SqlPred.scala:23-28`, `:195-228`). Inside a boolean, `IN` becomes one equality per literal, so
  a null member stays unknown on a miss (`SqlIn.scala:28-54`).
- `LIKE`/`NOT LIKE` stay a column filter when one side is a column; `ILIKE` lowers both sides and
  reuses the compare; `ESCAPE`, a binary `LIKE`, and a non-`LIKE` keyword name the node
  (`SqlPred.scala:83-113`). `ilike of <kind> is not supported` names a non-string side
  (`SqlPred.scala:124-132`).
- `IS NULL`/`IS NOT NULL` is a bool that is never unknown: a null input is true for `IS NULL` and
  false for `IS NOT NULL` (`SqlPred.scala:14-17`, `:233-241`).
- A bare boolean column is not a predicate: `SqlPred.compare` and `boolExpr` bind only comparisons,
  `IS [NOT] NULL`, `IN`, `BETWEEN`, `LIKE`/`ILIKE`, boolean text functions, and their
  `AND`/`OR`/`NOT` combinations, and name any other node (`SqlPred.scala:56-81`, `:195-228`).
- A filter the kernel cannot run on the column's kind is `<op> on <kind> is not supported`
  (`SqlConvert.scala:748-752`).

## GROUP BY, HAVING, and aggregates

Recognized aggregate functions are `count(*)`, `count(col)`, `count(DISTINCT col)`, `sum(col)`,
`min(col)`, `max(col)`, and `avg(col)`, each with exactly one argument (`SqlConvert.scala:350-375`);
`DISTINCT` on anything but `count` is refused, and `UNIQUE` names the node
(`SqlConvert.scala:344-357`).

- **Keys.** A group has any number of keys. A column key stays put; a date or timestamp literal is
  one compute; arithmetic appends, then groups (`SqlConvert.scala:441-467`). A key must be Int32,
  Int64, Utf8, Decimal, Date, or Timestamp — `group key <kind> is not supported` names any other
  (`SqlConvert.scala:445-449`, `:463-467`); an arithmetic leaf must be Int32 or Int64
  (`SqlConvert.scala:485-490`). An integer literal is the 1-based select item (`group ordinal <n>
  is outside the select list`, `SqlConvert.scala:416-431`); a name that is not a column of the
  frame and matches exactly one select alias groups by that expression, and two items with that
  alias are refused (`SqlGroupAlias.scala:18-39`). Every key must match one select item; an
  unselected key is refused (`SqlGroup.scala:64-68`, `:98`).
- **Measures.** The kernel emits the keys first, then the measures the select asked for; the output
  follows the select list (`SqlGroup.scala:12-16`, `:29-62`). `count(col)` counts non-null values
  and stays zero when the group saw only nulls; `count(*)` counts rows
  (`SqlGroup.scala:16-17`, `SqlConvert.scala:212`). `avg` divides the sum by the non-null count;
  an average of no present value is null (`SqlGroup.scala:17-19`). A decimal sum keeps the source
  scale, has 38 digits, is null when no value was present, and refuses a 39th digit; a decimal min
  or max keeps
  the source precision and scale (`SqlGroup.scala:18-20`). A group has one distinct count
  (`SqlGroup.scala:45-46`). Date and Timestamp keys and sources leave the classic bundle: the
  kernels group, order, and count days and microseconds but do not sum them (`SqlGroup.scala:20-22`,
  `:211-246`).
- **Measure kinds.** `sum` takes int, long, float, or decimal — `sum of a string is not supported`
  names a string (`SqlGroup.scala:179-186`); `min`/`max` take those plus string, date, or timestamp
  (`SqlGroup.scala:188-193`); `count(DISTINCT ...)` takes int, long, string, decimal, date, or
  timestamp (`SqlGroup.scala:195-200`); `count(col)` takes int, long, float, string, decimal, date,
  or timestamp (`SqlGroup.scala:202-207`).
- **Shapes that stay decimal.** A fractional literal times a sum, or that product divided by
  another sum, stays decimal (`SqlFormula.scala:12-18`); `sum / sum` stays the float ratio
  (`SqlGroup.scala:24-25`, `:101-107`).
- **HAVING.** `HAVING` filters the group output; a selected group key compares like an aggregate
  output column, including date, timestamp, and time; AND and OR use the same three-valued compute
  as `WHERE` (`SqlGroup.scala:616-658`, `:738-774`, `:830-847`, `:918-932`). Without `GROUP BY`,
  `HAVING` names the node (`SqlConvert.scala:122-123`).

## Set operations, CTEs, and derived tables

- **Set operations.** `UNION ALL`, `UNION` (distinct), `INTERSECT [ALL]`, and `EXCEPT [ALL]` of two
  or more compatible selects (`SqlUnion.scala:27-48`, `:50-55`). Column kinds widen by ordinal:
  int beside long becomes Int64, int beside decimal takes that decimal widened to hold the int,
  two decimals take the wider scale and integer width, and any float beside an int, long,
  decimal, or the other float kind becomes Float64; any other pair is `union column kinds
  disagree` and a width mismatch is `union columns disagree` (`SqlUnion.scala:113-127`,
  `:155-160`, `:181-210`) — and names come from the first arm. `UNION` distinct keeps the first copy of each tuple, nulls
  compare equal; `INTERSECT`/`EXCEPT` keep first-seen left tuples that do or do not appear on the
  right; the `ALL` forms keep or subtract copies by multiplicity, in left order
  (`SqlUnion.scala:12-19`, `:57-69`). An arm that is a scalar becomes one row of that long, named
  by its alias or `count` (`SqlUnion.scala:98-111`). `LIMIT`/`FETCH` over the set follows the
  plain-select rules, and `ORDER BY` orders output columns, positions, or computed expressions but
  still accepts only Int32, Int64, Float64, Utf8, and Decimal keys (`SqlUnion.scala:129-147`,
  `:173-179`, `:181-195`).
- **Non-recursive `WITH`.** Each item is a named row select; later items may use earlier ones;
  column aliases, when present, rename the CTE output and must match its width —
  `CTE columns disagree` (`SqlWith.scala:11-15`, `:43-59`). A duplicate name is `duplicate CTE name
  <name>` (`SqlWith.scala:31-32`), and a CTE whose body is a scalar is refused
  (`SqlWith.scala:83-85`).
- **Recursive `WITH`.** One name, `UNION ALL` only: the seed runs once and must not reference the
  name; each step reads only the previous step and must reference the name exactly once; an empty
  step stops (`SqlRecursive.scala:12-18`, `:21-62`). Violations: `a recursive with has one name`,
  `a recursive with must be union all`, `a recursive seed must not reference its name`,
  `a recursive term must reference the name` / `... once` (`SqlWith.scala:24-25`,
  `SqlRecursive.scala:32-45`, `:74`).
- **Derived tables.** A parenthesized select in `FROM` runs as its own select; the alias is the
  table name and is required; a column list renames the output and must match the inner width —
  `the derived table names a different width` (`SqlDerived.scala:11-17`, `:20-59`). A pivot, an
  `UNPIVOT`, and a `LATERAL` values list name the node (`SqlDerived.scala:24`, `:40`).
- **LATERAL.** An uncorrelated body is the same derived table; one equality to the outer row joins
  that key and keeps every matching inner row; a non-equality stays refused —
  `correlation needs the same int, long, decimal, or text` (`SqlLateral.scala:9-14`, `:29-44`).

## Subqueries

- **Uncorrelated scalar.** Beside a comparison it becomes the one value it returns: the inner select
  runs once, a long value is stored in the outer column's kind, zero rows and a null cell match
  nothing, and two or more rows fail the query (`SqlScalar.scala:14-18`, `:53-71`). In a projection
  it becomes one column, null when the select returns zero rows or a null cell
  (`SqlScalar.scala:31-35`, `:87-98`). A correlated body in either position is
  `a correlated subquery is not supported` (`SqlScalar.scala:60-61`, `:79-80`).
- **Correlated scalar.** One equality to an outer column: the inner rows are grouped by that key
  and joined back; a scalar with no inner row is null, and two or more inner rows for one outer key
  fail the query with `a correlated scalar returned more than one row`; the select must be one
  column (`SqlCorrelate.scala:10-16`, `:134-166`, `:177-196`). Keys must be the same int, long,
  text, or decimal of the same precision and scale (`SqlCorrelate.scala:221-229`, `:243-244`).
- **Correlated aggregates.** A correlated `sum`, `min`, `max`, or `average` beside a comparison is
  the grouped inner side joined back: one or two outer equality keys, local filters first, the
  inner `FROM` may join, a decimal sum uses that scale, a numeric coefficient widens the result to
  float, and a null sum does not match (`MinMatch.scala:19-28`, `:31-67`, `:285-300`). Average
  divides the grouped sum by the non-null count (`MinMatch.scala:23-24`). `min` and `max` accept
  date and timestamp columns; `sum` and `average` refuse them (`MinMatch.scala:319-330`). Any other
  correlated shape names the node (`MinMatch.scala:238-239`).
- `IN` lists fold constant arithmetic in their members: a decimal member such as `1.0 + 1.0`
  or `2.0 * 3.0` is folded and rescaled to the column's decimal, and an integer beside a decimal
  folds the same way. A number in a date, timestamp, or time list is refused by name — `a number
  is not a date` and its kin — rather than cast (`SqlIn.scala:282-320`).
- **IN of a subquery.** One key — a column or one expression the binder places; the subquery's
  `FROM` may be a derived table, and a grouped subquery applies
  one aggregate `HAVING` (`count`, `sum`, `min`, `max`) whose key is the `IN` key
  (`SqlSubquery.scala:15-24`, `:30-44`, `:208-222`, `:241-250`, `:360-405`). `NOT IN` of
  an uncorrelated subquery matches nothing when the key contains a null; otherwise it keeps the
  left join's unmatched partner (`SqlSubquery.scala:19-21`, `:302-326`). A correlated `NOT IN`
  keeps an outer row whose subquery is empty, and a null on the equality key never joins, so it
  does not poison other rows (`SqlSubquery.scala:20-21`, `SqlCorrelate.scala:52-55`). A join key
  must be an int, a long, a decimal, a date, or a timestamp (`SqlSubquery.scala:165-176`).
- **Pairs.** `(a, b) IN ((1, 2), (3, 4))` and `(a, b) IN (SELECT x, y ...)` with exactly two
  produced columns (`SqlIn.scala:87-104`, `SqlSubquery.scala:46-64`). A null in either inner key
  makes `NOT IN` match nothing (`SqlSubquery.scala:62`).
- **Inside `OR`, `NOT`, `CASE` and the select list.** `EXISTS` and `IN (SELECT ...)` of one key are
  boolean columns there. `IN` is unknown on a miss when the outer key is null or the subquery has a
  null, and false when the subquery is empty (`SqlExists.scala`). `EXISTS` with a `<>`, a pair of
  keys, and an `IN` that refers to the outer row are refused there.
- **EXISTS.** One equi-join key, one inner group per key so a repeated match does not multiply the
  outer row, and at most one `<>` of another outer column using the distinct inner values
  (`SqlFrom.scala:424-428`, `:457-483`). The inner select may not carry `DISTINCT`, joins,
  `GROUP BY`, `HAVING`, `ORDER BY`, a limit, or an aggregate — `exists does not aggregate`
  (`SqlFrom.scala:442-454`). Nulls: a null inner value does not satisfy `<>`; a null outer value
  matches nothing; `NOT EXISTS` keeps every other outer row, including a null outer value
  (`SqlExists.scala:10-18`). Violations name the shape: `exists needs one outer column`,
  `exists inequality needs the same int, long, or string kind`, `column <name> is on both sides of
  the exists`, `exists inequality needs unique column names` (`SqlFrom.scala:456-460`,
  `SqlExists.scala:48-52`, `:67-70`, `:115-117`, `:175-177`).
- **Nesting.** A subquery inside a subquery is `a nested subquery is not supported` wherever the
  walk finds one (`SqlSubquery.scala:27`, `:123-124`, `:420-440`, `SqlFrom.scala:467-468`,
  `MinMatch.scala:143-144`).

## Windows

`SqlWindow` binds ranking and running-aggregate windows in a select list
(`SqlWindow.scala:13-28`):

| Function | Frame semantics | Source |
| --- | --- | --- |
| `row_number()`, `rank()`, `dense_rank()` over `PARTITION BY`/`ORDER BY` | one appended Int64 column; `rank` and `dense_rank` need an `ORDER BY` | `SqlWindow.scala:83-91`, `:64-65` |
| `sum(col)`, `count(col)`/`count(*)`, `avg(col)` | the whole partition without `ORDER BY`, otherwise RANGE unbounded preceding to the current row, peers included | `SqlWindow.scala:101-126` |
| `lag(col[, offset[, default]])`, `lead(...)` | literal offset (default 1) and literal default typed to the column's kind | `SqlWindow.scala:95-96`, `:320-334`, `:348-379` |
| `first_value(col)`, `last_value(col)` | honor the frame | `SqlWindow.scala:97-98`, `:336-346` |

- `IGNORE NULLS` skips null source rows on `lag`, `lead`, `first_value`, and `last_value`; the
  default is RESPECT NULLS, and `IGNORE NULLS` on any other function names the node
  (`SqlWindow.scala:21-22`, `:306-318`).
- A named window expands `OVER w` from `WINDOW w AS (...)`; a window may not refer to another
  named window, and an `OVER w` that also adds clauses names the node (`SqlWindow.scala:39-51`,
  `:140-150`, `:23-27`).
- An explicit frame may name `UNBOUNDED PRECEDING`/`FOLLOWING`, `CURRENT ROW`, or a literal
  `N PRECEDING`/`FOLLOWING` (`0..Int.MaxValue`), in `ROWS` or `RANGE`
  (`SqlWindow.scala:225-239`, `:262-297`). A RANGE literal offset is a value distance on a single
  numeric `ORDER BY` key, peers included; a multi-key or non-numeric RANGE offset, and a frame on a
  ranking function or on `lag`/`lead`, name the node (`SqlWindow.scala:23-26`, `:218-221`,
  `:241-260`).
- Refused outright: anything but `OVER`, `DISTINCT`/`UNIQUE`, `FILTER`, `KEEP`, a window `HAVING`
  or `LIMIT`, and any function outside the table above (`SqlWindow.scala:99`, `:132-138`).
  `NULLS FIRST`/`LAST` inside a window `ORDER BY` names the element (`SqlWindow.scala:180-181`).

## CASE and CAST

- **CASE.** Searched or simple, one or more `WHEN` arms each with a `THEN`, and an `ELSE`; a
  missing `ELSE` is refused (`SqlCase.scala:10-17`, `:26-28`). A simple case compares the switch to
  each `WHEN` value; a null switch matches no arm, so `ELSE` runs; a null condition is not true, so
  that arm is skipped; a null arm yields null when chosen (`SqlCase.scala:13-16`, `:57-77`). The
  arms are one kind: an int arm beside a decimal arm takes that scale, and an int arm is not
  widened to long (`SqlCase.scala:119-148`, `:150-166`). A searched arm may test `LIKE`/`ILIKE`
  (`SqlPred.scala:190-193`).
- **CAST.** Numeric conversions the kernel runs and that agree with DuckDB: int and long among
  themselves; int, long, float, or double to float or double; int or long to `decimal(p, s)`;
  decimal to double; float or double to an integer, rounding half to even on the exact binary
  value; decimal to an integer, rounding half away from zero on the exact value — either rounds
  first and then refuses a value that does not fit, naming the value and the kind, and a NaN or
  an infinity refuses the same way (`SqlCast.scala:13-20`, `:74-94`). Temporal conversions: a string to `DATE`
  or `TIMESTAMP` parses `YYYY-MM-DD` and `YYYY-MM-DD[T ]HH:MM:SS[.ffffff]`; `DATE` to `TIMESTAMP`
  is midnight; `TIMESTAMP` to `DATE` truncates toward its day, flooring before the epoch; `DATE`
  or `TIMESTAMP` to varchar formats, and a year outside 0001..9999 has no text; a temporal cast
  to itself is the identity; a number beside a temporal kind is refused in both directions
  (`SqlCast.scala:16-20`, `:88-94`). A date or timestamp literal still folds in `SqlDate`
  (`SqlCast.scala:20`, `:33`). `CAST` to an unsized varchar (`text`, `string`, `varchar`,
  `character varying`) runs for int, long, bool, string, date, and timestamp: digits,
  `true`/`false`, identity, the I/O text forms, and null stays null (`SqlCast.scala:21-23`,
  `:41-43`, `:55`, `:75-79`, `:93`). A decimal target must name precision and scale, at most 18
  digits (`SqlCast.scala:25`, `:62-63`, `:66-72`). A decimal of more than 18 digits, as a sum is,
  casts to a shorter decimal; a value that does not fit fails. Refused: float or decimal to varchar, a sized
  varchar, a boolean target, a `FORMAT` clause, and any conversion the kernel does not run —
  each names the node (`SqlCast.scala:15-20`, `:23-25`, `:36`, `:39`, `:46`, `:64`, `:72`).

## Scalar function catalog

Binder order matters: the first binder that claims the name wins, and `length` is last so a more
specific name is not classified as `length` (`SqlExpr.scala:123-152`).

| Function | Accepted form | Notes | Source |
| --- | --- | --- | --- |
| `date_diff`/`datediff(part, start, end)` | part literal `day`, `month`, or `year`; two dates | counts part boundaries crossed from start to end, an Int64, negative when end is before start; a timestamp side is cast to its day; a null side is null | `SqlDateDiff.scala:16-19`, `:50-59` |
| `date_trunc('minute', col)` | exactly this unit; Int64 epoch input | `minute of <kind> is not supported` names another input | `SqlExpr.scala:159-178` |
| `regexp_replace(col, pattern, replacement)` | the exact host pattern and replacement strings; Utf8 only | `replace of <kind> is not supported` | `SqlExpr.scala:180-200` |
| `length(col)` | one argument, a text or a list | UTF-16 length, or the elements of a list | `SqlExpr.scala:202-212` |
| `substring`/`substr(s, from[, for])` | the `FROM`/`FOR` named form, the comma form, and a missing length | 1-based literal start at least 1, non-negative literal length, UTF-16 units; a missing length returns the rest | `SqlSubstring.scala:12-19`, `:31-96` |
| `coalesce(a, b, ...)` | two or more arguments, null arguments skipped | arms one kind; int beside decimal takes that scale | `SqlCoalesce.scala:7-14`, `:29-49` |
| `nullif(a, b)` | two arguments | `NULLIF(a, NULL)` is `a`; a null compare does not make the condition unknown | `SqlCoalesce.scala:13-14`, `:51-86` |
| `upper`, `lower` | Utf8 | one Unicode code point at a time | `SqlString.scala:8-12`, `:31-32`, `:58-70` |
| `trim`, `ltrim`, `rtrim` | Utf8; optional character list | default drops Unicode space separators; `TRIM(BOTH 'x' FROM s)` supported | `SqlString.scala:11-13`, `:33-35`, `:40-48` |
| `concat(...)` | one or more Utf8 values | skips a null argument; empty when every argument is null | `SqlString.scala:13-14`, `:117-133` |
| `reverse` | Utf8 | by Unicode grapheme cluster, matching DuckDB | `SqlString.scala:15-16`, `:53-56` |
| `||` | Utf8 on both sides | null if either side is null | `SqlString.scala:14`, `:104-115` |
| `concat_ws(sep, values...)` | Utf8 separator plus one or more values | a null separator is null; null values are skipped; all null is the empty string | `SqlConcatWs.scala:7-14`, `:21-43` |
| `position(needle IN source)` | the `IN` form only; the comma form is refused, matching DuckDB | 1-based UTF-16 start, 0 if missing, empty needle is 1, a null side is null | `SqlPosition.scala:10-17`, `:31-40` |
| `strpos`, `instr(source, needle)` | two arguments, haystack first | same result rules as `POSITION` | `SqlPosition.scala:20-22`, `:42-46` |
| `left`, `right` | Utf8 plus an int or long count | UTF-16 units; a negative count drops from the other end | `SqlTextCall.scala:18-19`, `:66-81` |
| `repeat` | Utf8 plus an int or long count | a non-positive count is empty | `SqlTextCall.scala:19`, `:82-89` |
| `contains`, `starts_with`/`prefix`, `ends_with`/`suffix` | two Utf8 values | case-sensitive with literal wildcards; boolean results usable as predicates | `SqlTextCall.scala:19-20`, `:90-113`, `:180-184` |
| `lpad`, `rpad` | Utf8, an int-only count, Utf8 fill | width is code points | `SqlTextCall.scala:20-21`, `:114-129` |
| `replace`, `translate` | three Utf8 values | non-overlapping left to right; code-point mapping, a repeated `from` character keeps the first mapping | `SqlTextCall.scala:21-22`, `:130-145` |
| `split_part` | Utf8, Utf8 delimiter, int or long 1-based index | 0 or out of range is empty; a negative index counts from the end | `SqlTextCall.scala:23`, `:146-153` |
| `ascii` | Utf8 | the first Unicode code point, or 0 if empty | `SqlTextCall.scala:21`, `:154-161` |
| `chr` | an int32 code point only; a bigint is refused | a surrogate or an out-of-range code point names it | `SqlTextCall.scala:22`, `:32`, `:162-169` |
| `extract(part from expr)` | year, month, day, hour, second, dow/dayofweek, doy/dayofyear, quarter, week, isodow, isoyear on an int32 day or int64 epoch; minute on an int64 epoch only | `<part> of <kind> is not supported` names another input | `SqlExpr.scala:64-115` |

A `DISTINCT` or `UNIQUE` text call, or a wrong argument count, is unsupported; a null argument
makes the call a null of its result kind — text, boolean, or int
(`SqlTextCall.scala:10-12`, `:186-191`, `:214-224`). A refused argument names the function and the
kind: `<name> of <kind> is not supported` (`SqlTextCall.scala:204-210`).

## Structs, lists, and maps

A query reads inside the nested columns of a Parquet file (`SqlNested.scala`). The results are those
of DuckDB, and `TestSqlNestedAccess` compares them.

| Form | Gives |
| --- | --- |
| `s.a`, `t.s.a`, `s.a.b` | a field of a struct, at any depth. Case does not matter in the name |
| `s['a']`, `(expr).a`, `struct_extract(s, 'a')` | the same |
| `[a, b]`, `ARRAY[a, b]`, `list_value(...)`, `list_pack(...)` | a list value (`SqlList.scala`, `TestSqlListCore1672`). Null elements keep their place; `[]` is empty; nested lists unify recursively. Numeric elements promote to one type (int and long to long, a float to float, a double to double, and a decimal holding an int at its scale) |
| `CAST(s AS T[])`, `TRY_CAST(s AS T[])` | parse text in DuckDB's bracketed list form, including quoting and backslash escapes. A malformed list is a user error for `CAST` and null for `TRY_CAST`; a bad element in `TRY_CAST` is a null element |
| `CAST(l AS VARCHAR)` | render a list in DuckDB's `[a, b]` form, quoting text elements when empty, `NULL`, padded with space, or holding a delimiter, bracket, brace, parenthesis, quote, backslash, colon, or equals sign |
| `CAST(l AS T2[])` | cast every element between list element types, including nested lists; `CAST(l AS BIGINT[])`, `CAST(l AS VARCHAR[])` |
| `l[i]`, `list_extract(l, i)`, `array_extract`, `list_element` | an element of a list. The first is 1 and the last is -1. A place outside the list is null |
| `m[k]` | the value of a key of a map, or null when the map does not have it |
| `len(l)`, `length(l)`, `array_length(l)` | how many elements a list has, as a `BIGINT` |
| `cardinality(x)` | how many elements a list or entries a map has |
| `list_contains(l, v)`, `list_has`, `array_contains`, `array_has` | whether an element equals `v`. Usable as a condition |

These work in the select list, `WHERE`, `ON`, `GROUP BY`, `HAVING`, `ORDER BY`, windows and
subqueries. A list value also works as an arm of `CASE` and `COALESCE`; a list with an explicit
`NULL` arm keeps the other arm's type. A key of `GROUP BY`, `ORDER BY`, `DISTINCT` or a join is one
plain value, not a whole struct, list or map: whole-list comparison, grouping, ordering, `DISTINCT`
and joins are still refused by name. A fixed-size array type such as `INT[2]` is refused by name
(the cast handles `INT[]` only). A slice `l[1:2]` is refused.

- A table name wins over a struct column of the same name, so `t.a` is column `a` of table `t`.
- A column named by the parser's own words needs quotes: `s."inner"`.
- The parser does not read `l[1].x`. Write `l[1]['x']` or `(l[1]).x`.
- An item without an alias has the name of the field: `s.a` gives `a`. `l[1]` gives `l[1]`.
- Refused: a slice `l[1:2]`, and a struct read by a number.

`unnest(l)` gives one row for each element of a list (`SqlUnnest.scala`, `TestSqlUnnest`):

```sql
SELECT o.id, i.qty, p.name
FROM orders o, unnest(o.items) i
JOIN products p ON p.id = i.product_id
```

- In `FROM` it stands after the table that it reads: after a comma, `CROSS JOIN`, or `JOIN ... ON`,
  with or without `LATERAL`. A row whose list is null or empty is dropped. `LEFT JOIN unnest(l) u ON
  true` keeps it, with a null element.
- `unnest(l) u(x)` names the element `x`, `unnest(l) u` names it `u`, and `unnest(l)` names it
  `unnest`. When the elements are structs, `u.a` is a field of one.
- In the select list, `SELECT id, unnest(l) FROM t` opens the rows that `WHERE` left. A select has
  one such list. With `GROUP BY` it has to be a key.
- Refused: a map, `WITH ORDINALITY`, `unnest` as the first table of `FROM`, inside another
  expression or beside a window function, and a `LEFT JOIN` with another condition than `true`.

## Literals, types, and nulls

`ColumnKind` is `Int32`, `Int64`, `Float64`, `Bool`, `Utf8`, `Float32`, `Date`, `Timestamp`, and
`Decimal(precision, scale)` (`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/WideSchema.scala:21-23`).

- **Integers.** An integer literal is Int32 when it fits, otherwise Int64
  (`SqlExpr.scala:261-263`). A literal compared with an int column is range-checked:
  `<value> does not fit an int column` (`SqlExpr.scala:249-253`).
- **Floating and decimal.** A fractional token is a scaled decimal, not a float: `DecimalLiteral`
  parses it with scale equal to the digits after the dot and precision the larger of that scale and
  the significant digits, so `0.00` is `decimal(2, 2)` (`DecimalLiteral.scala:5-11`, `:15-34`). An
  exponent is refused — `a decimal exponent is not supported` — and more than 18 digits is refused
  (`DecimalLiteral.scala:18-19`, `:27-28`, `:57-58`; `DecimalRules.MaxPrecision = 18`,
  `modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/DecimalRules.scala:14`,
  `:21-29`). Beside a Float64 column a fractional literal stays Float64
  (`SqlExpr.scala:237-242`); an integer compared with a scaled decimal gains that scale
  (`SqlExpr.scala:24-26`).
- **Strings.** A quoted string in a trim, substring, or other text call, and a string beside a
  string column, is a UTF-8 literal, not a date (`SqlString.scala:160-164`, `SqlPred.scala:253-268`).
  A quoted string that is a value of its own, in a select list, a `CASE` arm, or a group key, is
  text too, whatever it looks like: `SELECT '2024-01-15'` is a string, as in DuckDB. It is read as
  a date, a timestamp, or a time where the other side of a comparison, a `BETWEEN`, or an `IN` is
  one, computed sides such as `CAST(ts AS DATE)` included (`SqlPred.scala`, `literalAs`). Beside an
  Int32 or Int64 column it is a day count or a second count, for tables that store dates that way.
  A malformed
  date-shaped string is `<text> is not a date` (`SqlDate.scala:120`, `:126`, `:131`). A null string
  literal is refused (`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/WideSchema.scala:15-16`,
  `SqlExpr.scala:37-38`).
- **Dates and intervals.** `DATE '...'` and `CAST('...' AS DATE)` are a Date, and the timestamp and
  time forms are a Timestamp and a Time. A date plus or minus a whole number is a Date, and a date
  minus a date is the Int64 count of days between them (`SqlDateMath.scala`). Beside an integer
  column the literal is a day count beside an Int32 column, midnight
  seconds beside an Int64 column, `ColumnLiteral.Date` days beside a Date column, and midnight
  microseconds beside a Timestamp column (`SqlDate.scala:13-16`, `:64-70`). A timestamp literal
  without a fraction is int64 seconds beside an Int64 column or `ColumnLiteral.Timestamp`
  microseconds beside a Timestamp column; with a fraction it binds only beside a Timestamp column
  (`SqlDate.scala:37-48`, `:76-85`). Comparisons, `BETWEEN` bounds, and `IN` lists accept date and
  timestamp literals beside Date and Timestamp columns (`SqlPred.scala:284-298`,
  `SqlBetween.scala:148-159`, `:299-326`, `SqlIn.scala:247-279`). A month or year interval steps the
  first of a month from a date — `a month interval needs the first of the month` — a day interval
  subtracts, and anything else, including an interval on a timestamp, is `that interval is not
  supported` (`SqlDate.scala:17-19`, `:133-170`).
- **Booleans.** `ColumnKind.Bool` exists, but SQL has no literal for it: no binder claims
  `TRUE`/`FALSE` (`SqlExpr.scala:31-62`), and a boolean column's values come from predicates,
  `IS [NOT] NULL`, `IN`, `BETWEEN`, `CASE` conditions, and the boolean text functions
  (`SqlTextCall.scala:90-113`, `:180-184`).
- **Nulls.** A comparison against null is not true, so a filter drops the row — `count(col)` uses
  exactly this by filtering `col = col` (`SqlConvert.scala:228-232`); `count(*)` counts every row
  (`SqlConvert.scala:212`, `:362`). `IS NULL`/`IS NOT NULL` is the only null test that is never
  unknown (`SqlPred.scala:14-17`). `IN` treats a null list member as unknown, so it can be omitted
  without changing which rows stay (`SqlIn.scala:19-21`, `:223-237`). `NOT IN` of a subquery whose
  key contains a null matches nothing when uncorrelated; correlated, a null poisons only the outer
  rows that join it (`SqlSubquery.scala:19-21`, `SqlCorrelate.scala:52-55`). `BETWEEN` with a null
  on any side matches neither side, and `NOT BETWEEN` can still keep the other side
  (`SqlBetween.scala:98-102`, `:109-111`). Aggregates skip nulls: `count(col)` counts non-null
  values, `avg` divides by the non-null count and is null when nothing was present, and a decimal
  sum, min, or max is null when no value was present (`SqlGroup.scala:16-20`). `EXISTS` skips null
  inner values, and a null outer value matches nothing (`SqlExists.scala:13-15`).

## Tables

The `tables` map keys name the `FROM` items, matched case-insensitively
(`SqlConvert.scala:717-725`). An unknown table is `table <name> is not registered`
(`SqlConvert.scala:725`). A table without a wide schema is `the table has no wide schema`
(`SqlConvert.scala:668-673`). An unknown column is `column <name> is not in the table`
(`SqlConvert.scala:641-658`, `SqlFrom.scala:408-412`). A `WITH` item's name joins the table map for
the statement body, and a derived table's alias is its name (`SqlWith.scala:18-36`,
`SqlDerived.scala:25-34`). A pivot or `UNPIVOT` on a table or derived name names the node
(`SqlConvert.scala:689-690`, `SqlDerived.scala:24`).

An engine (`ScarletEngine.create()` or `javaapi.sql.Engine.create()`) also owns an internal
in-memory catalog (`SqlCatalog.scala`, `EngineCatalog.scala`). Its statements run through the
existing `engine.sql(statement, tables)` overloads with an empty caller map for catalog-only work:

- `CREATE [OR REPLACE] [TEMP|TEMPORARY] TABLE [IF NOT EXISTS] t (col type [NULL|NOT NULL] [DEFAULT constant], ...)`
- `CREATE [OR REPLACE] [TEMP|TEMPORARY] TABLE [IF NOT EXISTS] t [(col, ...)] AS SELECT ...`
- `INSERT INTO t [(col, ...)] VALUES (...), (...)` and `INSERT INTO t [(col, ...)] SELECT ...`;
  omitted columns take their default or `NULL`, `NOT NULL` is checked on every row, and casts use
  the SQL cast rules
- `DROP TABLE [IF EXISTS] t [CASCADE|RESTRICT]`
- `CREATE [OR REPLACE] [TEMP|TEMPORARY] VIEW [IF NOT EXISTS] v [(col, ...)] AS SELECT ...`;
  `DROP VIEW [IF EXISTS] v [CASCADE|RESTRICT]`

Views share the table namespace in each of `main` and `temp`, store only their select text and
optional column list, and bind it again in their own scope on each read against the current
catalog snapshot. They see later table changes, a `SELECT *` view follows the base table's current
columns, and a missing base table fails when the view is read. A table alias column list
(`t x(y)`) renames a prefix of the relation's columns and too many names is refused. A view's
column list does the same for its output; repeated output names get `_1`, `_2` suffixes. `CREATE
VIEW IF NOT EXISTS` leaves any existing same-named relation untouched. Replacing a table with a
view (or the reverse), dropping a table as a view (or the reverse), and `INSERT`, `UPDATE` or
`DELETE` against a view are errors; `CASCADE` and `RESTRICT` are accepted and ignored as in
DuckDB 2.0.1. Materialized, recursive, secure and option (`WITH (...)`) views are refused by name.
Direct and indirect cycles are accepted at creation where DuckDB accepts them and fail with an
`infinite recursion` error when read. View creation bumps the catalog version, so prepared-query
caches are invalidated when a view or a table it reads changes.

Columns support the existing stored kinds; constraints other than `NULL`, `NOT NULL` and a constant
`DEFAULT` (`PRIMARY KEY`, `UNIQUE`, `CHECK`, `FOREIGN KEY`, generated columns and `COLLATE`), sized
types, `LIKE`, indexes, `INSERT OR REPLACE`/conflict clauses and multiple-table drops are refused by
name. A `TEMP` table lives in its own namespace and shadows a same-named main table. Writes return
one BIGINT `Count` row for `INSERT` and CTAS, and an empty rows result for `CREATE TABLE` and
`DROP TABLE`. Writes execute eagerly and atomically under one engine lock; a failed statement
leaves the previous catalog snapshot untouched. Queries and prepared statements bind the catalog
snapshot of their run, and prepared caches include the catalog version. Caller-supplied `tables`
remain read-only; referencing a name present both there and in the catalog is a named ambiguity
error, while an unused collision does not fail. Closing the engine clears the catalog and refuses
later table statements. Stateless `Sql.run` and `Sql.prepare` remain stateless and refuse these
statements, naming the engine requirement. `engine.explain` does not execute a write.

## explain

`Sql.explain` returns the stable, readable description of what the statement will run — the plan
and the path the planner chooses for it — and executes nothing (`Sql.scala:87-94`). It converts with
the scalar branches deferred to the rows they would fold, so a statement whose result is a scalar
describes the plan of the rows its aggregate reads; the fold is an action on those rows, not a plan
node (`SqlConvert.scala:88-104`, `SqlConvert.scala:142-143`, `:168-169`). A `Value` that still
reaches the binding is `explain does not compute a scalar` (`SqlConvert.scala:103-104`).

## Refusal messages

The generic refusal names the JSQLParser node: `<Node> is not supported`
(`SqlConvert.scala:727-728`). Refusals go through `ScarletFailure.classified`, which returns a
`ScarletUserFailure` or, when the message contains `not supported`, a `ScarletUnsupportedFailure`;
both are `IllegalArgumentException`s
(`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/ScarletException.scala:82-101`).
The `SqlRel` refusals — a computed column needs known input columns, group keys, a wide sort
schema, and a column ordinal within the width — are all `ScarletUserFailure`s (`SqlRel.scala:31-88`).
The named refusals the converter raises deliberately:

| Message | Raised when | Source |
| --- | --- | --- |
| `requirement failed: sql must not be empty` | an empty statement | `Sql.scala:51-53`, `:70-72`, `:87-89` |
| `Function is not supported` | `substring(s FOR n)` without `FROM`, at parse time | `SqlSubstring.scala:40-42` |
| `more than one statement is not supported` | text after the first semicolon | `SqlParse.scala` |
| `<clause> is not supported` | a clause the parser accepts and the converter does not read | `SqlClauses.scala` |
| `the statement did not parse within <n> ms` | the parser's time limit | `SqlParse.scala` |
| `table <name> is not registered` | an unknown `FROM` name | `SqlConvert.scala:725` |
| `column <name> is not in the table` | an unknown column | `SqlConvert.scala:648`, `:657`; `SqlFrom.scala:411` |
| `the table has no wide schema` | a table whose plan carries no wide schema | `SqlConvert.scala:672` |
| `explain does not compute a scalar` | a `Value` reaches the explain binding | `SqlConvert.scala:104` |
| `a join key must be an int, a long, a decimal, a date, a timestamp, ...` | a join, `IN`, or `EXISTS` key of another kind | `SqlFrom.scala:227-229`, `:463-465`; `SqlSubquery.scala:174-176` |
| `table <name> is already joined` | the same table joined twice | `SqlFrom.scala:156`, `:173`, `:195` |
| `Join is not supported` | an `ON` conjunct naming neither side | `SqlFrom.scala:305` |
| `a left join filter must name the right side` | a left-side `ON` conjunct on an outer join | `SqlFrom.scala:301` |
| `column <name> is on both sides of the join` | an unqualified name two inputs have | `SqlFrom.scala:858`, `:876` |
| `<op> on <kind> is not supported` | a filter the kernel cannot run on the kind | `SqlConvert.scala:751`; `SqlSubquery.scala:357` |
| `ilike of <kind> is not supported` | an `ILIKE` side that is not text | `SqlPred.scala:132` |
| `a group needs a column` | an empty key list after binding | `SqlConvert.scala:127` |
| `group ordinal <n> is outside the select list` | a `GROUP BY` ordinal out of range | `SqlConvert.scala:426-428` |
| `group key <kind> is not supported` | a group key of another kind | `SqlConvert.scala:449`, `:467`, `:490` |
| `group key list contains a null entry` | a null `GROUP BY` entry | `SqlConvert.scala:412` |
| `alias <name> names more than one select item` | a `GROUP BY` alias matching two items | `SqlGroupAlias.scala:39` |
| `several aggregates need a group` | aggregates with non-aggregate items, no `GROUP BY` | `SqlConvert.scala:176` |
| `avg needs a group` | the scalar `avg` fold | `SqlConvert.scala:238` |
| `distinct of <kind> is not supported` | `count(DISTINCT ...)` of another kind | `SqlConvert.scala:251`; `SqlGroup.scala:200` |
| `sum of <kind> is not supported` / `sum of a string is not supported` | a `sum` source the kernel cannot sum | `SqlConvert.scala:273`, `:277`; `SqlGroup.scala:185-186` |
| `min of <kind> is not supported` / `<name> of <kind> is not supported` | an extremum, extract/date part, or text-function argument of another kind | `SqlConvert.scala:281`, `:291`; `SqlGroup.scala:193`; `SqlExpr.scala:102`, `:115`, `:178`, `:200`; `SqlString.scala:70`, `:100`, `:113`, `:130`; `SqlSubstring.scala:85`; `SqlPosition.scala:63`, `:65`; `SqlConcatWs.scala:38`, `:42`; `SqlTextCall.scala:210` |
| `count of <kind> is not supported` | a `count(col)` source of another kind | `SqlGroup.scala:207` |
| `a group has one distinct count` | two distinct counts in one group | `SqlGroup.scala:46` |
| `limit must not be negative` / `offset must not be negative` | a negative `LIMIT`/`OFFSET` | `SqlFinish.scala:246`, `:257`, `:261` |
| `union columns disagree` / `union column kinds disagree` | set-operation arms of another width or kind | `SqlUnion.scala:120`, `:122` |
| `a recursive with has one name` | several items, one recursive | `SqlWith.scala:25` |
| `duplicate CTE name <name>` | a repeated CTE name | `SqlWith.scala:32` |
| `CTE columns disagree` | a column list of another width | `SqlWith.scala:55`; `SqlRecursive.scala:94`, `:115` |
| `a recursive with must be union all` | a recursive body of another shape | `SqlRecursive.scala:32`, `:36`, `:74` |
| `a recursive seed must not reference its name` / `a recursive term must reference the name` / `... once` | recursive reference violations | `SqlRecursive.scala:39`, `:43`, `:45` |
| `the derived table names a different width` | a derived column list of another width | `SqlDerived.scala:50` |
| `a nested subquery is not supported` | a subquery inside a subquery | `SqlSubquery.scala:27`; `SqlFrom.scala:468`; `MinMatch.scala:144` |
| `a correlated subquery is not supported` | a correlation that cannot be linked, or a correlated body in a scalar position | `SqlFrom.scala:756` (raised at `:787`, `:790`, `:796`); `MinMatch.scala:239`; `SqlScalar.scala:61`, `:80` |
| `a scalar subquery must be one column` | a correlated scalar selecting several columns | `SqlCorrelate.scala:180` |
| `a correlated scalar returned more than one row` | two or more inner rows for one outer key | `SqlCorrelate.scala:196` |
| `correlation needs the same int, long, decimal, or text` | correlation keys of another kind or scale | `SqlCorrelate.scala:244`; `SqlLateral.scala:36` |
| `in needs one key` | an `IN` subquery key that is not one | `SqlSubquery.scala:28`, raised at `:160`, `:163`, `:206`, `:234-235`, `:253`, `:292`, `:412-413` |
| `exists needs one outer column` | an `EXISTS` without exactly one link | `SqlFrom.scala:456`, `:460`; `SqlExists.scala:48`, `:52` |
| `exists does not aggregate` | an aggregate inside `EXISTS` | `SqlFrom.scala:454` |
| `exists inequality needs the same int, long, or string kind` | the `<>` sides of another kind | `SqlExists.scala:69` |
| `column <name> is on both sides of the exists` | an ambiguous `<>` side | `SqlExists.scala:117`; `SqlFrom.scala:704` |
| `exists inequality needs unique column names` | duplicate outer names on the `<>` path | `SqlExists.scala:177` |
| `a pattern is not ordered` | reflecting `LIKE`/`UNLIKE` | `SqlFrom.scala:770` |
| `<text> is not a date` | a malformed date literal | `SqlDate.scala:120`, `:126`, `:131` |
| `that interval is not supported` / `a month interval needs the first of the month` | an unsupported interval shape | `SqlDate.scala:140`, `:150`, `:153`, `:161`, `:170` |
| `a decimal literal is empty` / `a decimal exponent is not supported` / `decimal value does not fit precision <p>` / `decimal literal <token>` | decimal literal validation | `DecimalLiteral.scala:17`, `:19`, `:58`, `:55` |
| `<value> does not fit an int column` | an integer literal beside an int column out of range | `SqlExpr.scala:252` |
| `<name> is not supported` | a string or bool in a Float32 `IN` list | `SqlIn.scala:248`, `:252`; `SqlConvert.scala:728` |
| `correlation of <kind> is not supported` | a correlated null sample of another kind | `SqlCorrelate.scala:219` |
| `a group did not emit <name>` | a measure the group kernel did not emit | `SqlConvert.scala:318`; `SqlGroup.scala:321`, `:339`; `SqlCorrelate.scala:238`; `SqlSubquery.scala:342`, `:347`; `MinMatch.scala:314` |

## Examples

Short examples using only the public APIs on `origin/main`, in the style of the `externaluser`
suites. Each compiles against the built modules (Scala 3.10.1, Homebrew JDK 17).

### Rows, a group, and a scalar

```scala
import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

object SqlReferenceRows:
  def main(args: Array[String]): Unit =
    val orders: Dataset[Row] = Dataset.fromColumns(
      Vector(
        Column.int32("customer", Array(1, 1, 2, 2, 3)),
        Column.int64("amount", Array(40L, 15L, 20L, 80L, 5L)),
      ),
    )
    Sql.run(
      "select customer, sum(amount) as total from orders group by customer order by customer",
      Map("orders" -> orders),
    ) match
      case QueryResult.Rows(rows) => rows.collect().foreach(row => println(row.cells))
      case QueryResult.Value(total, _) => println(total)
    // A lone count(*) is a scalar: it computes at run time and returns an Option[Long].
    Sql.run("select count(*) from orders", Map("orders" -> orders)) match
      case QueryResult.Value(n, _) => println(n) // Some(5)
      case QueryResult.Rows(_) => ()
```

### An engine overload and explain

```scala
import com.ewoodbury.scarlet.api.{Column, Dataset, ScarletEngine}
import com.ewoodbury.scarlet.core.{ScarletConf, Row}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

object SqlReferenceEngine:
  def main(args: Array[String]): Unit =
    val engine = ScarletEngine(ScarletConf(threadPoolSize = 2))
    val events: Dataset[Row] = Dataset.fromColumns(
      Vector(
        Column.int32("kind", Array(1, 2, 1, 3)),
        Column.utf8("name", Array("a", "b", "c", "d")),
      ),
    )
    // explain runs no action; it describes the plan the planner chooses.
    // There is no engine overload: run under engine.scoped so the plan is
    // planned under the engine's conf.
    println(
      engine.scoped(
        Sql.explain("select kind, count(*) from events group by kind", Map("events" -> events)),
      ),
    )
    // The run itself is wrapped in engine.scoped; the row result's later action
    // runs as an engine action, so it stays under the engine's runtime.
    engine.scoped(
      Sql.run("select kind from events where kind <> 2", Map("events" -> events)),
    ) match
      case QueryResult.Rows(rows) => engine.collect(rows).foreach(row => println(row.cells))
      case QueryResult.Value(total, _) => println(total)
```

### Per-query options, a case, and nulls

```scala
import scala.concurrent.duration.DurationInt

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.{QueryOptions, Row}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

object SqlReferenceOptions:
  def main(args: Array[String]): Unit =
    val sales: Dataset[Row] = Dataset.fromColumns(
      Vector(
        Column.int32("id", Array(1, 2, 3)),
        Column.decimal("amount", 10, 2, Array(1050L, 2000L, 750L)),
        Column.nullableUtf8("note", Array("x", "", "z"), Array(true, false, true)),
      ),
    )
    val options = QueryOptions(timeout = Some(30.seconds))
    // The binding and any scalar aggregate compute under the options; the returned
    // rows retain them, so the count below runs under the same options.
    Sql.run(
      "select id, amount from sales where note is null or amount > 0",
      Map("sales" -> sales),
      Seq.empty,
      options,
    ) match
      case QueryResult.Rows(rows) => println(rows.count())
      case QueryResult.Value(total, _) => println(total)
```

## Java user functions (assignment 1206)

Java hosts can register `static` application methods and call them from SQL. The set is immutable,
belongs to one `com.ewoodbury.scarlet.javaapi.sql.Engine`, and is supplied when the engine is
created; there is no global registry.

```java
import java.lang.invoke.MethodHandles;
import com.ewoodbury.scarlet.javaapi.sql.Engine;
import com.ewoodbury.scarlet.javaapi.sql.SqlFunction;
import com.ewoodbury.scarlet.javaapi.sql.SqlFunctions;

SqlFunction risk = SqlFunction.of(MethodHandles.lookup(), Fraud.class, "risk");
SqlFunctions functions = SqlFunctions.builder()
    .add("risk", risk)
    .build();
try (Engine engine = Engine.create(functions)) {
    QueryResult scores = engine.sql(
        "select customer, risk(amount, country) as score from payments where risk(amount, country) > 0.9",
        tables);
}
```

`SqlFunction.of(lookup, owner, "method")` resolves an unoverloaded static method;
`of(lookup, owner, "method", MethodType)` selects one overload; `of(MethodHandle)` accepts any
bound handle, including an instance method bound to an object or a Scala object method. Names are
case-insensitive and cannot collide with a built-in SQL name. Supported parameter and result types
are `int`, `long`, `float`, `double`, `boolean`, `String`, `LocalDate`, `Instant`, `LocalTime`,
`BigDecimal`, `UUID`, and `byte[]`; arity is zero through eight. A `BigDecimal` result requires
`decimalResult(precision, scale)`.

Options are immutable value methods on `SqlFunction`: `acceptNulls()` passes a Java null to
object-typed parameters instead of skipping the call (it is refused when every parameter is
primitive), and `notDeterministic()` prevents the planner from moving, merging, folding, or
repeating the call. A primitive null argument always yields SQL null without calling the method.
Argument conversions are checked when the statement is bound: the exact kind, `int` to `long`, and
`int` to `double` are accepted; other mismatches name both types. An object result may be null.
A thrown exception is wrapped with the function name and keeps the original as its cause; an
`Error` is not swallowed.

`CASE` uses selection-aware masks: a function in a `THEN` or `ELSE` arm runs only on rows that
choose that arm, and conditions are evaluated only after earlier arms fail. In `WHERE` with `AND`,
cheap built-in conjuncts run before a conjunct containing a user function, in either written order.
`COALESCE` and `NULLIF` refuse user functions in this version. Text and binary results are ordinary
columns and count against the query memory limit. `explain` lists every user function name in the
plan. Two engines with different functions of the same name are independent.

## Vectorized function columns in Dataset and Table APIs

The same `SqlFunction` values can compute columns in a Scala `Dataset[Row]` (a `Table`) without
writing SQL. The import is `com.ewoodbury.scarlet.sql.*`:

```scala
import com.ewoodbury.scarlet.sql.*
val scored = payments.withFunctionColumn("score", risk, "amount", "country")
val kept = scored.filterFunction(positive, "score")
```

`withFunctionColumn(name, function, columns...)` appends one column to the input schema. Input
columns are matched by exact name. `filterFunction(function, columns...)` keeps rows where the
function returns true and drops false or null results; its function must return `boolean`. Both
plans use the same `ColumnExpr.UserCall` node, per-function hidden loop, argument checks, null
rules, exception wrapping, and memory accounting as SQL user functions. `explain()` lists the
function under the output column name. A missing column, wrong arity, unconvertible argument, or
repeated output name is refused when the plan is built, before an action runs. The input schema
must be known (for example `Dataset.fromRecords`, `Dataset.fromColumns`, a Parquet source, or a
prior function column).

For Java tables, `com.ewoodbury.scarlet.javaapi.sql.TableFunctions` provides the same operations:

```java
Table scored = TableFunctions.withColumn(payments, "score", risk, "amount", "country");
Table kept = TableFunctions.filter(scored, positive, "score");
```

package com.ewoodbury.scarlet.sql

import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind}

/** The hand-written checked queries. Add a case by appending one entry here. */
object CheckedQueryCorpusCases:

  private def int32(name: String): ColumnField = ColumnField(name, ColumnKind.Int32)
  private def int64(name: String): ColumnField = ColumnField(name, ColumnKind.Int64)
  private def text(name: String): ColumnField = ColumnField(name, ColumnKind.Utf8)
  private def bool(name: String): ColumnField = ColumnField(name, ColumnKind.Bool)
  private def real(name: String): ColumnField = ColumnField(name, ColumnKind.Float64)
  private def date(name: String): ColumnField = ColumnField(name, ColumnKind.Date)
  private def stamp(name: String): ColumnField = ColumnField(name, ColumnKind.Timestamp)

  private def i(value: Int): Cell = Cell.Int32(value)
  private def l(value: Long): Cell = Cell.Int64(value)
  private def f(value: Double): Cell = Cell.Float64(value)
  private def b(value: Boolean): Cell = Cell.Bool(value)
  private def s(value: String): Cell = Cell.Utf8(value)
  private def d(days: Int): Cell = Cell.Date(days)
  private def ts(micros: Long): Cell = Cell.Timestamp(micros)
  private val nul: Cell = Cell.Null

  private def tbl(
      name: String,
      fields: Vector[ColumnField],
      rows: Vector[Vector[Cell]],
  ): CorpusTable =
    CorpusTable(name, fields, rows)

  private def c(
      area: String,
      name: String,
      tables: Vector[CorpusTable],
      query: String,
  ): CorpusCase =
    CorpusCase(area, name, tables, query)

  // 2020-01-01, 2021-06-15, 2019-03-10, 2022-01-01, 2020-12-31.
  private val emps = tbl(
    "emps",
    Vector(
      int32("id"),
      text("dept"),
      int32("salary"),
      date("hired"),
      bool("active"),
      real("score"),
    ),
    Vector(
      Vector(i(1), s("eng"), i(100), d(18262), b(true), f(9.5)),
      Vector(i(2), s("eng"), i(200), d(18793), b(false), f(7.25)),
      Vector(i(3), s("ops"), i(150), d(17965), b(true), nul),
      Vector(i(4), s("ops"), nul, d(18993), b(true), f(8.0)),
      Vector(i(5), s("eng"), i(200), d(18627), b(false), f(9.5)),
    ),
  )

  private val depts = tbl(
    "depts",
    Vector(text("name"), int64("budget")),
    Vector(Vector(s("eng"), l(1000L)), Vector(s("ops"), l(500L)), Vector(s("lab"), l(700L))),
  )

  private val nums = tbl(
    "nums",
    Vector(int32("n")),
    Vector(Vector(i(1)), Vector(i(2)), Vector(i(2)), Vector(i(3)), Vector(i(3)), Vector(i(3))),
  )

  private val words = tbl(
    "words",
    Vector(text("w")),
    Vector(
      Vector(s("Alpha")),
      Vector(s("beta")),
      Vector(s("Gamma")),
      Vector(s("delta")),
      Vector(s("ALPHA")),
      Vector(s("")),
    ),
  )

  private val keys = tbl(
    "keys",
    Vector(int32("a"), text("v")),
    Vector(Vector(i(1), s("a")), Vector(nul, s("n1")), Vector(i(2), s("b"))),
  )

  private val vals = tbl(
    "vals",
    Vector(int32("k"), text("w")),
    Vector(Vector(i(1), s("x")), Vector(nul, s("nx")), Vector(i(2), s("y"))),
  )

  val all: Vector[CorpusCase] = Vector(
    // Windows.
    c(
      "windows",
      "rank and dense_rank keep ties",
      Vector(emps),
      "select id, dept, salary, rank() over (partition by dept order by salary desc) as r, dense_rank() over (partition by dept order by salary desc) as dr from emps order by dept, id",
    ),
    c(
      "windows",
      "row_number breaks ties by id",
      Vector(emps),
      "select id, row_number() over (partition by dept order by salary desc, id) as n from emps order by dept, id",
    ),
    c(
      "windows",
      "lag with a default",
      Vector(emps),
      "select id, lag(salary, 1, 0) over (order by id) as prev from emps order by id",
    ),
    c(
      "windows",
      "cumulative sum in a ROWS frame",
      Vector(emps),
      "select id, sum(salary) over (partition by dept order by id rows between unbounded preceding and current row) as running from emps order by dept, id",
    ),
    c(
      "windows",
      "average over a partition skips NULL",
      Vector(emps),
      "select id, dept, avg(score) over (partition by dept) as a from emps order by id",
    ),
    c(
      "windows",
      "first and last value over the whole partition",
      Vector(emps),
      "select id, first_value(salary) over (partition by dept order by id rows between unbounded preceding and unbounded following) as first, last_value(salary) over (partition by dept order by id rows between unbounded preceding and unbounded following) as last from emps order by id",
    ),
    c(
      "windows",
      "lead with a default",
      Vector(emps),
      "select id, lead(salary, 1, -1) over (order by id) as next from emps order by id",
    ),
    // Set operations.
    c(
      "set operations",
      "union deduplicates",
      Vector(emps),
      "select id from emps where dept = 'eng' union select id from emps where salary >= 200 order by 1",
    ),
    c(
      "set operations",
      "union all keeps duplicates",
      Vector(emps),
      "select id from emps where dept = 'eng' union all select id from emps where salary >= 200 order by 1",
    ),
    c(
      "set operations",
      "intersect",
      Vector(emps),
      "select id from emps where dept = 'eng' intersect select id from emps where salary >= 100 order by 1",
    ),
    c(
      "set operations",
      "except",
      Vector(emps),
      "select id from emps except select id from emps where dept = 'eng' order by 1",
    ),
    c(
      "set operations",
      "union all with a descending order",
      Vector(emps),
      "select id from emps where active union all select id from emps where dept = 'ops' order by 1 desc",
    ),
    // Aggregates.
    c(
      "aggregates",
      "count and count distinct by group",
      Vector(emps),
      "select dept, count(*) as n, count(salary) as paid, count(distinct id) as ids from emps group by dept order by dept",
    ),
    c(
      "aggregates",
      "sum and average with FILTER",
      Vector(emps),
      "select dept, sum(salary) filter (where salary > 100) as big, avg(score) filter (where active) as active_score from emps group by dept order by dept",
    ),
    c(
      "aggregates",
      "having keeps groups over one",
      Vector(emps),
      "select dept, count(*) as n from emps group by dept having count(*) > 1 order by dept",
    ),
    c(
      "aggregates",
      "min and max date by group",
      Vector(emps),
      "select dept, min(hired) as first, max(hired) as last from emps group by dept order by dept",
    ),
    c(
      "aggregates",
      "average and variance over a plain table",
      Vector(nums),
      "select avg(n) as a, sum(n) as total, count(distinct n) as distinct_n from nums",
    ),
    // NULL and three-valued logic.
    c(
      "nulls",
      "is null and is not null",
      Vector(emps),
      "select id from emps where salary is null or score is null order by id",
    ),
    c(
      "nulls",
      "or with a NULL comparison excludes the row",
      Vector(emps),
      "select id from emps where salary > 150 or salary < 100 order by id",
    ),
    c(
      "nulls",
      "coalesce and nullif",
      Vector(emps),
      "select id, coalesce(salary, -1) as s, nullif(dept, 'eng') as d from emps order by id",
    ),
    c(
      "nulls",
      "not of a NULL comparison excludes the row",
      Vector(emps),
      "select id from emps where not (salary > 100) order by id",
    ),
    c(
      "nulls",
      "NULL keys do not join",
      Vector(keys, vals),
      "select a, v, w from keys join vals on a = k order by a",
    ),
    c(
      "nulls",
      "left join keeps unmatched NULL keys",
      Vector(keys, vals),
      "select a, v, w from keys left join vals on a = k order by a nulls last, v",
    ),
    // Joins.
    c(
      "joins",
      "left join to departments",
      Vector(emps, depts),
      "select id, dept, budget from emps left join depts on dept = name order by id",
    ),
    c(
      "joins",
      "full outer join keeps both sides",
      Vector(emps, depts),
      "select id, dept, budget from emps full outer join depts on dept = name order by id nulls last, name",
    ),
    c(
      "joins",
      "self join on the department",
      Vector(emps),
      "select e1.id, e2.id from emps e1 join emps e2 on e1.dept = e2.dept and e1.id < e2.id order by e1.id, e2.id",
    ),
    c(
      "joins",
      "join with an empty right side",
      Vector(emps, tbl("none", Vector(int32("id")), Vector.empty)),
      "select emps.id from emps join none on emps.id = none.id order by emps.id",
    ),
    // CASE and CAST.
    c(
      "case and cast",
      "searched case with ELSE",
      Vector(emps),
      "select id, case when salary > 150 then 'high' when salary > 0 then 'low' else 'none' end as band from emps order by id",
    ),
    c(
      "case and cast",
      "simple case",
      Vector(emps),
      "select id, case dept when 'eng' then 1 else 0 end as is_eng from emps order by id",
    ),
    c(
      "case and cast",
      "case without ELSE yields NULL",
      Vector(emps),
      "select id, case when salary > 150 then 'high' end as band from emps order by id",
    ),
    c(
      "case and cast",
      "casts to text and back",
      Vector(emps),
      "select id, salary::varchar as s, dept::varchar as d from emps order by id",
    ),
    c(
      "case and cast",
      "cast a text literal to a date",
      Vector(emps),
      "select cast('2020-01-01' as date) as d, cast('2021-06-15 12:30:00' as timestamp) as t from emps limit 1",
    ),
    // Strings and numbers.
    c(
      "strings and numbers",
      "case, length and trim",
      Vector(words),
      "select w, upper(w) as u, lower(w) as l, length(w) as n, trim(w) as t from words order by w",
    ),
    c(
      "strings and numbers",
      "substr, replace and concat",
      Vector(words),
      "select w, substr(w, 2, 3) as part, replace(w, 'a', 'A') as rep, concat(w, '!') as bang from words order by w",
    ),
    c(
      "strings and numbers",
      "like and ilike patterns",
      Vector(words),
      "select w from words where w like 'A%' or w ilike 'alpha' order by w",
    ),
    c(
      "strings and numbers",
      "round, abs, ceil and floor",
      Vector(emps),
      "select id, round(score, 1) as r, abs(salary - 200) as diff, ceil(score) as up, floor(score) as down from emps order by id",
    ),
    c(
      "strings and numbers",
      "integer division and modulo",
      Vector(nums),
      "select n, n / 2 as half, n % 2 as odd from nums order by n",
    ),
    c(
      "strings and numbers",
      "power and sqrt",
      Vector(nums),
      "select power(2.0, n) as p, sqrt(n::double) as root from nums order by n",
    ),
    c(
      "strings and numbers",
      "string concatenation with NULL yields NULL",
      Vector(emps),
      "select id, dept || '-' || salary::varchar as label from emps order by id",
    ),
    // Ordering and distinctness.
    c(
      "ordering and distinctness",
      "multiple keys with mixed directions and NULLs last",
      Vector(emps),
      "select id, dept, salary from emps order by dept asc, salary desc nulls last, id",
    ),
    c(
      "ordering and distinctness",
      "limit and offset",
      Vector(emps),
      "select id from emps order by salary desc nulls last, id limit 2 offset 1",
    ),
    c(
      "ordering and distinctness",
      "distinct departments",
      Vector(emps),
      "select distinct dept from emps order by dept",
    ),
    c(
      "ordering and distinctness",
      "group by counts ordered by count then name",
      Vector(emps),
      "select dept, count(*) as n from emps group by dept order by n desc, dept",
    ),
    // CTEs and subqueries (smoke).
    c(
      "ctes and subqueries",
      "a plain cte",
      Vector(emps),
      "with x as (select dept, avg(salary) as a from emps group by dept) select dept, a from x order by dept",
    ),
    c(
      "ctes and subqueries",
      "scalar subquery in the select list",
      Vector(emps),
      "select id, (select count(*) from emps e2 where e2.dept = e.dept) as peers from emps e order by id",
    ),
    c(
      "ctes and subqueries",
      "in with a subquery",
      Vector(emps),
      "select id from emps where id in (select id from emps where active) order by id",
    ),
    // Dates (smoke; 1558 covers this in depth).
    c(
      "dates",
      "extract year from hired",
      Vector(emps),
      "select id, extract(year from hired) as y from emps order by id",
    ),
    c(
      "dates",
      "timestamp literal in a comparison",
      Vector(
        tbl(
          "events",
          Vector(text("name"), stamp("when_ts")),
          Vector(
            Vector(s("a"), ts(1_623_750_600_000_000L)),
            Vector(s("b"), ts(1_577_836_800_000_000L)),
          ),
        ),
      ),
      "select name from events where when_ts >= timestamp '2021-01-01 00:00:00' order by name",
    ),
  )

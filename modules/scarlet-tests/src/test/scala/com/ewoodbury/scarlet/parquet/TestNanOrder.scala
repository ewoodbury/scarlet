package com.ewoodbury.scarlet.parquet

import java.nio.file.Path

/** NaN is equal to itself and larger than every other number, as in DuckDB and Spark. */
final class TestNanOrder extends NestedAgainstDuckDb:

  private def file(name: String, options: String): Path =
    val path = dir.resolve(name)
    execute(s"""copy (
      select i::int as id, (i % 3)::int as k,
        case i % 7 when 0 then 'nan'::double when 1 then null when 2 then 'inf'::double
          when 3 then '-inf'::double when 4 then -0.0::double else (i % 5)::double end as d,
        case i % 7 when 0 then 'nan'::float when 1 then null when 2 then 'inf'::float
          when 3 then '-inf'::float else (i % 5)::float end as f,
        case i % 4 when 0 then 'nan'::double else (i % 6)::double end as e,
        case when i < 300 then 'nan'::double else i::double end as g
      from range(900) r(i)) to '$path' (format parquet, $options)""")
    path

  private lazy val files = Vector(
    file("plain.parquet", "row_group_size 2048"),
    file("groups.parquet", "row_group_size 300"),
    file("codes.parquet", "row_group_size 300, dictionary_size_limit 100000"),
  )

  private def agree(queries: String*): Unit = files.foreach(same(_, queries*))

  private val columns = Vector("d", "f", "e", "g")
  private val operators = Vector("=", "<>", "<", "<=", ">", ">=")

  test("a column against a constant") {
    val values = Vector("2.0", "0.0", "1000.0", "cast('nan' as double)")
    agree(
      (for column <- columns; op <- operators; value <- values
      yield s"select count(*) from t where $column $op $value")*,
    )
  }

  test("NOT of a comparison, BETWEEN and IN") {
    agree(
      columns.flatMap { c =>
        Vector(
          s"select count(*) from t where not ($c > 2.0)",
          s"select count(*) from t where not ($c < 2.0)",
          s"select count(*) from t where not ($c = 2.0)",
          s"select count(*) from t where not ($c <> 2.0)",
          s"select count(*) from t where $c between 1.0 and 3.0",
          s"select count(*) from t where $c not between 1.0 and 3.0",
          s"select count(*) from t where $c in (1.0, 3.0)",
          s"select count(*) from t where $c not in (1.0, 3.0)",
          s"select count(*) from t where $c = $c",
          s"select count(*) from t where $c <> $c",
          s"select count(*) from t where $c > 2.0 and k = 1",
          s"select count(*) from t where $c > 2.0 or k = 1",
        )
      }*,
    )
  }

  test("two columns") {
    agree(
      operators.flatMap { op =>
        Vector(
          s"select count(*) from t where d $op e",
          s"select count(*) from t where e $op g",
          s"select id, d $op e from t order by id",
          s"select id, case when d $op e then 1 else 0 end from t order by id",
        )
      }*,
    )
  }

  test("a value of a comparison") {
    agree(
      columns.flatMap(c => operators.map(op => s"select id, $c $op 2.0 from t order by id"))*,
    )
  }

  test("order, top rows and windows") {
    agree(
      // A FLOAT is not a sort key yet.
      columns.filterNot(_ == "f").flatMap { c =>
        Vector(
          s"select id, $c from t order by $c, id",
          s"select id, $c from t order by $c desc, id",
          s"select id, $c from t order by $c desc nulls last, id limit 200",
          s"select id, rank() over (order by $c desc nulls last) from t order by id",
          s"select id, max($c) over (partition by k) from t order by id",
          s"select id, min($c) over (partition by k) from t order by id",
          s"select id, max($c) over (partition by k order by id) from t order by id",
        )
      }*,
    )
  }

  test("groups, DISTINCT and aggregates") {
    agree(
      columns.flatMap { c =>
        Vector(
          s"select max($c) from t",
          s"select min($c) from t",
          s"select min($c), max($c), count($c) from t where id % 7 = 0",
          s"select k, min($c), max($c) from t group by k order by k",
          s"select k, min($c), max($c), sum(id) from t where $c > 1.0 group by k order by k",
          s"select greatest($c, 1.0), least($c, 1.0) from t order by id",
        )
      }*,
    )
  }

  test("window extremes of a FLOAT") {
    agree(
      "select id, max(f) over (partition by k) from t order by id",
      "select id, min(f) over (partition by k) from t order by id",
      "select id, max(f) over (partition by k order by id) from t order by id",
    )
  }

  test("DISTINCT and set operations") {
    agree(
      "select distinct d from t order by d",
      "select distinct e from t order by e",
      "select distinct g from t order by g",
      "select d from t intersect select e from t order by 1",
      "select d from t except select e from t order by 1",
      "select d from t union select e from t order by 1",
    )
  }

  test("words for NaN and infinity in a CAST") {
    agree(
      Vector("nan", "NaN", "inf", "-Infinity", "+inf").flatMap { word =>
        Vector(
          s"select cast('$word' as double) from t where id = 0",
          s"select cast('$word' as float) from t where id = 0",
          s"select try_cast('$word' as double) from t where id = 0",
        )
      }*,
    )
  }

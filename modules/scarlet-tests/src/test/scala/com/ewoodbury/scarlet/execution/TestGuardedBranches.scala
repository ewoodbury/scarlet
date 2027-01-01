package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.{Cell, Row}
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/** A branch of a CASE fails only for the rows that take it. */
class TestGuardedBranches extends AnyFlatSpec with Matchers with SqlQueryCheck:

  private val count = 24
  private val tables: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array.tabulate(count)(identity)),
        WideInput.nullableLongs(
          "x",
          Array.tabulate(count)(r => if r % 4 == 0 then 5_000_000_000L + r else r.toLong),
          Array.tabulate(count)(_ % 7 != 5),
        ),
        WideInput.nullableStrings(
          "s",
          Array.tabulate(count)(r => if r % 3 == 0 then "bad" else s"${r * 3}"),
          Array.tabulate(count)(_ % 8 != 7),
        ),
        WideInput.ints("n", Array.tabulate(count)(r => if r % 5 == 0 then Int.MaxValue else r)),
        WideInput
          .nullableInts("z", Array.tabulate(count)(_ % 4), Array.tabulate(count)(_ % 9 != 8)),
        WideInput.doubles("d", Array.tabulate(count)(r => if r % 6 == 0 then 1e300 else r / 2.0)),
      ),
      3,
    ),
  )

  private val values = Vector(
    "case when x < 2000000000 then cast(x as int) end",
    "case when x >= 2000000000 then 0 else cast(x as int) end",
    "case when x >= 2000000000 then 0 when x is null then -1 else cast(x as int) + 1 end",
    "case when x < 2000000000 then cast(x as int) * 2 else 7 end",
    "case when s <> 'bad' then cast(s as int) end",
    "case when s = 'bad' then -1 else cast(s as int) end",
    "case s when 'bad' then -1 else cast(s as int) end",
    "case when s <> 'bad' and id > 2 then cast(cast(s as double) * 2 as int) end",
    "case when s <> 'bad' then cast(s as decimal(9, 2)) end",
    "case when s <> 'bad' then case when cast(s as int) > 20 then cast(s as int) - 20 else 0 end end",
    "case when s = 'bad' then 'no' when cast(s as int) > 20 then 'big' else 'small' end",
    "case when n < 1000 then n + 1 else n end",
    "case when n < 1000 then n * 1000 else 0 end",
    "case when n < 1000 then -n - 5 else 0 end",
    "case when z <> 0 then n // z end",
    "case when z = 0 then -1 else n % z end",
    "case when z <> 0 then 100 // z else 0 end",
    "case when z <> 0 and n // z > 3 then 1 else 0 end",
    "case when d < 1e9 then cast(d as int) else -1 end",
    "coalesce(case when x < 2000000000 then cast(x as int) end, 3)",
    "coalesce(case when s = 'bad' then 0 end, cast(s as int))",
    "coalesce(nullif(z, 0), n // 7)",
    "case when id < 0 then 1 // 0 else 2 end",
  ).map(text => text.replace("1e9", "1000000000.0"))

  private val statements = values.flatMap { value =>
    Vector(
      s"select id, $value as r from t order by id",
      s"select count($value) as c, max($value) as m from t",
      s"select $value as r, count(*) as c from t group by 1 order by 1 nulls last",
    )
  } ++ Vector(
    "select id from t where id < 0 or (s <> 'bad' and cast(s as int) > 20) order by id",
    "select id from t where s is null or s = 'bad' or cast(s as int) > 20 order by id",
    "select id from t where z <> 0 and n // z > 3 order by id",
    "select id from t where coalesce(case when z <> 0 then n // z end, 0) > 2 order by id",
    "select z, sum(case when x < 2000000000 then cast(x as int) else 0 end) as r from t group by z order by 1 nulls last",
    "select id, sum(case when z <> 0 then id // z end) over (order by id) as r from t order by id",
  )

  "a branch that is not taken" should "not fail the query, as in DuckDB" in {
    val failed = statements.flatMap { sql =>
      scala.util.Try(duckPaths(sql, tables)).failed.toOption.map { error =>
        s"$sql\n    ${error.toString.take(220)}"
      }
    }
    withClue(failed.mkString("\n", "\n", "\n"))(failed.size shouldBe 0)
  }

  /** DuckDB fails these. What the first side decides does not depend on the second. */
  private val settled = Vector(
    "select id from t where not (z = 0 or n // z > 3) order by id",
    "select id, z <> 0 and n // z > 3 as r from t order by id",
    "select id, z = 0 or n // z > 3 as r from t order by id",
    "select id, z = 0 or z = 1 or (n // z > 3 and n // (z - 1) > 5) as r from t order by id",
    "select id, x is not null and x < 2000000000 and cast(x as int) + 1 > 4 as r from t order by id",
    "select count(*) filter (where z <> 0 and n // z > 3) as c from t",
  )

  "the second side of an AND or an OR" should "not fail where the first one decides" in {
    settled.foreach { sql =>
      val safe = sql
        .replace("// z", "// nullif(z, 0)")
        .replace("// (z - 1)", "// nullif(z - 1, 0)")
        .replace("cast(x", "try_cast(x")
      withClue(sql) {
        duckPaths(safe, tables)
        answer(sql) shouldBe answer(safe)
      }
    }
  }

  private def answer(sql: String): Vector[Vector[Cell]] =
    Sql.run(sql, tables) match
      case QueryResult.Rows(rows) => rows.collect().map(_.cells).toVector
      case QueryResult.Value(_, rows) => rows.collect().map(_.cells).toVector

  "a branch that is taken" should "still fail for a value that does not fit" in {
    Vector(
      "select case when x > 0 then cast(x as int) end as r from t",
      "select case when id > 0 then cast(s as int) end as r from t",
      "select case when id > 0 then n + 1 end as r from t",
      "select case when id > 0 then n // z end as r from t",
      "select coalesce(z, n + 1, 0) as r, case when id >= 0 then n * 3 end as q from t",
    ).foreach { sql =>
      withClue(sql)(an[Exception] should be thrownBy Sql.run(sql, tables).as[One])
    }
  }

  private final case class One(r: Option[Int])

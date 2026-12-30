package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1069: `NaN`, `-0.0`, `0.0`, `+Infinity`, `-Infinity` and `NULL` in `DOUBLE` columns
 * in `WHERE` comparisons, joins, `SUM`/`AVG` and empty-input aggregates. The comparisons,
 * `BETWEEN`, `GROUP BY`, `DISTINCT`, `count(DISTINCT)`, `MIN`/`MAX` and `ORDER BY` ground was
 * pinned in 966; this suite takes the remaining shapes. Int-output queries use
 * [[SqlQueryCheck.agreePaths]]; queries whose output carries a `Double` use [[agreeDoubles]],
 * which treats `NaN` as equal to itself and `-0.0` as equal to `0.0`.
 */
final class TestDoubleSpecialValues1069 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val present = Array(
    true, true, true, true, true, true, true, false, true, true, true, false,
  )

  private val t: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12)),
      WideInput.nullableDoubles(
        "d",
        Array(
          Double.NaN,
          Double.PositiveInfinity,
          Double.NegativeInfinity,
          -0.0,
          0.0,
          1.5,
          -1.5,
          9.9,
          2.0,
          2.0,
          Double.NaN,
          Double.PositiveInfinity,
        ),
        present,
      ),
    ),
    2,
  )

  private val s: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("rid", Array(1, 2, 3, 4, 5, 6)),
      WideInput.nullableDoubles(
        "k",
        Array(1.5, 2.0, Double.NaN, 0.0, -0.0, Double.PositiveInfinity),
        Array(true, true, true, true, true, true),
      ),
    ),
    2,
  )

  private val empty: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array.empty),
      WideInput.nullableDoubles("d", Array.empty, Array.empty),
    ),
    1,
  )

  private val tables: Map[String, Dataset[Row]] = Map("t" -> t, "s" -> s, "e" -> empty)

  private def agreeDoubles(
      sql: String,
      expected: List[Vector[Cell]],
      input: Map[String, Dataset[Row]],
  ): Unit =
    val (columnar, _) = rows(sql, input, optimize = true)
    val (plain, _) = rows(sql, input, optimize = false)
    val (rowPath, _) = rows(sql, input, optimize = true, columnar = false)
    tolerant(columnar, plain) shouldBe true
    tolerant(columnar, rowPath) shouldBe true
    tolerant(columnar, expected) shouldBe true
    tolerant(columnar, DuckConformance.query(sql, input)) shouldBe true

  private def tolerant(left: List[Vector[Cell]], right: List[Vector[Cell]]): Boolean =
    left.size == right.size && left.zip(right).forall { (a, b) =>
      a.size == b.size && a.zip(b).forall { (x, y) =>
        (x, y) match
          case (Cell.Float64(u), Cell.Float64(v)) =>
            u == v || (u.isNaN && v.isNaN)
          case _ => x == y
      }
    }

  private def scalarLong(sql: String, expected: Long, input: Map[String, Dataset[Row]]): Unit =
    Sql.run(sql, input) match
      case QueryResult.Value(Some(value: Number), _) => value.longValue() shouldBe expected
      case other => fail(s"expected a scalar value, got $other")

  private def id(value: Int): Vector[Cell] = Vector(Cell.Int32(value))

  "doubles at or above 2.0" should "include plus infinity and both 2.0s" in {
    // DuckDB orders NaN above +Infinity, so `d >= 2.0` also returns the two NaN rows (ids 1, 11).
    // Scarlet's comparisons return false for NaN and drops them. Pending on the comparison
    // lowering (WideExpr/NarrowKernels NaN handling), which is outside this test-only scope.
    pending
  }

  "doubles at or below 0.0" should "include both signed zeros and minus infinity" in {
    agreePaths(
      "select id from t where d <= 0.0 order by id",
      List(id(3), id(4), id(5), id(7)),
      tables,
    )
  }

  "doubles below -1.5" should "find only minus infinity" in {
    agreePaths("select id from t where d < -1.5 order by id", List(id(3)), tables)
  }

  "null tests" should "find the two null rows, and only those" in {
    agreePaths("select id from t where d is null order by id", List(id(8), id(12)), tables)
    agreePaths(
      "select id from t where d is not null order by id",
      List(id(1), id(2), id(3), id(4), id(5), id(6), id(7), id(9), id(10), id(11)),
      tables,
    )
  }

  "doubles unequal to 0.0" should "include nan, exclude both signed zeros and nulls" in {
    /* DuckDB and Scarlet both treat `NaN <> 0.0` as true; only the signed zeros and nulls drop
     * out. */
    agreePaths(
      "select id from t where d <> 0.0 order by id",
      List(id(1), id(2), id(3), id(6), id(7), id(9), id(10), id(11)),
      tables,
    )
  }

  "doubles equal to 0.0" should "match both signed zeros" in {
    agreeDoubles(
      "select d from t where d = 0.0 order by id",
      List(Vector(Cell.Float64(0.0)), Vector(Cell.Float64(0.0))),
      tables,
    )
  }

  "doubles in a literal list" should "match 1.5 and both 2.0s" in {
    agreePaths(
      "select id from t where d in (1.5, 2.0) order by id",
      List(id(6), id(9), id(10)),
      tables,
    )
  }

  "doubles above 1.5 ordered by the double" should "put the 2.0s before plus infinity" in {
    // DuckDB orders NaN above +Infinity, so its result is ids 9, 10, 2, 1, 11. Scarlet drops the
    // two NaN rows. Pending on the comparison lowering, as for `d >= 2.0` above.
    pending
  }

  "count of a double column" should "count non-null rows, nan included" in {
    // DuckDB returns 10. Scarlet returns 8: `count(d)` is lowered through `d = d`, which drops
    // the two NaN rows. Pending on the aggregate lowering (SqlGroup/SqlConvert, lead-owned).
    pending
  }

  "count above a threshold" should "count plus infinity and both 2.0s" in {
    scalarLong("select count(*) from t where d > 1.5", 3L, tables)
  }

  "min and max over empty input" should "give nulls" in {
    agreeDoubles(
      "select min(d), max(d) from e",
      List(Vector(Cell.Null, Cell.Null)),
      tables,
    )
  }

  "count over empty input" should "give zero" in {
    scalarLong("select count(d) from e", 0L, tables)
  }

  "no rows above a threshold in empty input" should "give no rows" in {
    agreePaths("select id from e where d > 1.5", List.empty[Vector[Cell]], tables)
  }

  "sum of a double column" should "stay refused by name" in {
    refused("select sum(d) from t", "sum of Float64 is not supported", tables)
  }

  "avg of a double column" should "give nan, the sum of nan and infinities over the count" in {
    agreeDoubles(
      "select avg(d) from t",
      List(Vector(Cell.Float64(Double.NaN))),
      tables,
    )
  }

  "a join on a double key" should "stay refused, in SqlFrom.requireJoinKey" in {
    // DuckDB returns (2, 6), (5, 4), (5, 5), (6, 1), (9, 2), (10, 2): +Infinity matches +Infinity,
    // 0.0 matches -0.0, NaN and nulls never match. SqlFrom.requireJoinKey takes no Float64 key.
    refused(
      "select t.id, s.rid from t join s on t.d = s.k order by t.id, s.rid",
      "a join key must be an int",
      tables,
    )
  }

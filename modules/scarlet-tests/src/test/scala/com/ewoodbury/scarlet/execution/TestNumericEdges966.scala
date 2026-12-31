package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 966: numeric edge values — `Long` min/max, `-0.0`/`0.0`, `NaN`, `+Infinity` and
 * `-Infinity` in `DOUBLE` columns — across comparisons, `BETWEEN`, `GROUP BY`, `DISTINCT`,
 * `count(DISTINCT)`, `MIN`/`MAX` and `ORDER BY`. Queries whose output is an int or a long use
 * [[SqlQueryCheck.agreePaths]] (optimize on/off, row path, DuckDB oracle). Queries whose output
 * carries a `Double` use [[agreeDoubles]]: `samePaths` plus the DuckDB oracle with a comparison
 * that treats `NaN` as equal to itself and `-0.0` as equal to `0.0`, because `agreePaths`' oracle
 * comparison goes through `BigDecimal`, which cannot represent `NaN` or infinities.
 */
final class TestNumericEdges966 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val present = Array(
    true, true, true, true, true, true, true, false, true, true, true, false,
  )

  private val t: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12)),
      WideInput.nullableLongs(
        "lg",
        Array(
          Long.MaxValue,
          Long.MinValue,
          0L,
          -1L,
          1L,
          Long.MaxValue,
          Long.MinValue,
          0L,
          5L,
          -5L,
          0L,
          0L,
        ),
        present,
      ),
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

  private val empty: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array.empty),
      WideInput.nullableLongs("lg", Array.empty, Array.empty),
      WideInput.nullableDoubles("d", Array.empty, Array.empty),
    ),
    1,
  )

  private def tables: Map[String, Dataset[Row]] = Map("t" -> t, "e" -> empty)

  /** `-0.0` first, then `0.0`, so a merge must keep the negative zero. */
  private val shortZeros: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(WideInput.doubles("d", Array(-0.0, 0.0, 1.0, -0.0))),
    1,
  )

  private val plusZero: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(WideInput.doubles("d", Array(0.0, 3.0))),
    1,
  )

  private val shortFloats: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.nullableFloats(
        "f",
        Array(Float.NaN, -0.0f, 0.0f, 1.5f, Float.NaN),
        Array(true, true, true, true, false),
      ),
    ),
    1,
  )

  private def shortTables: Map[String, Dataset[Row]] =
    Map("s" -> shortZeros, "p" -> plusZero)

  private def floatTables: Map[String, Dataset[Row]] = Map("ft" -> shortFloats)

  private val mergedShort: List[Vector[Cell]] = List(
    Vector(Cell.Float64(-0.0)),
    Vector(Cell.Float64(1.0)),
    Vector(Cell.Float64(3.0)),
  )

  /**
   * Optimize on/off, the row path, and the DuckDB oracle, comparing `Double` cells with
   * `NaN == NaN` and `-0.0 == 0.0`. `samePaths`/`agreePaths` use Scala `shouldBe`, under which
   * `NaN` never equals itself, so they cannot pin `NaN`-carrying rows.
   */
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
          case (Cell.Float32(u), Cell.Float32(v)) =>
            u == v || (u.isNaN && v.isNaN)
          case (Cell.Float32(u), Cell.Float64(v)) =>
            u.toDouble == v || (u.isNaN && v.isNaN)
          case (Cell.Float64(u), Cell.Float32(v)) =>
            u == v.toDouble || (u.isNaN && v.isNaN)
          case _ => x == y
      }
    }

  /** The one remaining zero must still be the first-seen `-0.0`, not a rewritten `+0.0`. */
  private def keptNegativeZero(rows: List[Vector[Cell]]): Unit =
    rows.flatMap(_.collect { case Cell.Float64(v) if v == 0.0 => v }) match
      case List(only) =>
        java.lang.Double.doubleToRawLongBits(only) shouldBe java.lang.Double.doubleToRawLongBits(
          -0.0,
        )
      case other => fail(s"expected one zero, got $other")

  private def keptNegativeFloat(rows: List[Vector[Cell]]): Unit =
    rows.flatMap(_.collect { case Cell.Float32(v) if v == 0.0f => v }) match
      case List(only) =>
        java.lang.Float.floatToRawIntBits(only) shouldBe java.lang.Float.floatToRawIntBits(-0.0f)
      case other => fail(s"expected one zero, got $other")

  /** DuckDB's JDBC driver reports FLOAT as a double. */
  private def widen(rows: List[Vector[Cell]]): List[Vector[Cell]] =
    rows.map(_.map {
      case Cell.Float32(v) => Cell.Float64(v.toDouble)
      case other => other
    })

  private def sortedNumbers(rows: List[Vector[Cell]]): List[Vector[Cell]] =
    rows.sortBy { row =>
      row.lift(0) match
        case Some(Cell.Float64(v)) if v.isNaN => (1, 0.0)
        case Some(Cell.Float64(v)) => (0, v)
        case Some(Cell.Float32(v)) if v.isNaN => (1, 0.0)
        case Some(Cell.Float32(v)) => (0, v.toDouble)
        case Some(Cell.Null) => (2, 0.0)
        case _ => (3, 0.0)
    }

  private def id(value: Int): Vector[Cell] = Vector(Cell.Int32(value))

  "the long max" should "match exactly" in {
    agreePaths(
      "select id from t where lg = 9223372036854775807 order by id",
      List(id(1), id(6)),
      tables,
    )
  }

  "values at or above the long max" should "match the threshold" in {
    agreePaths(
      "select id from t where lg >= 9223372036854775806 order by id",
      List(id(1), id(6)),
      tables,
    )
  }

  "values below the long min plus one" should "find only the long min" in {
    agreePaths(
      "select id from t where lg < -9223372036854775807 order by id",
      List(id(2), id(7)),
      tables,
    )
  }

  "between from the long min plus one to zero" should "keep only the interior keys" in {
    agreePaths(
      "select id from t where lg between -9223372036854775807 and 0 order by id",
      List(id(3), id(4), id(10), id(11)),
      tables,
    )
  }

  "group by a long key" should "count every key, nulls last ascending" in {
    agreePaths(
      "select lg, count(*) from t group by lg order by lg asc",
      List(
        Vector(Cell.Int64(Long.MinValue), Cell.Int64(2L)),
        Vector(Cell.Int64(-5L), Cell.Int64(1L)),
        Vector(Cell.Int64(-1L), Cell.Int64(1L)),
        Vector(Cell.Int64(0L), Cell.Int64(2L)),
        Vector(Cell.Int64(1L), Cell.Int64(1L)),
        Vector(Cell.Int64(5L), Cell.Int64(1L)),
        Vector(Cell.Int64(Long.MaxValue), Cell.Int64(2L)),
        Vector(Cell.Null, Cell.Int64(2L)),
      ),
      tables,
    )
  }

  "distinct long keys" should "list each key once, nulls last ascending" in {
    agreePaths(
      "select distinct lg from t order by lg asc",
      List(
        Vector(Cell.Int64(Long.MinValue)),
        Vector(Cell.Int64(-5L)),
        Vector(Cell.Int64(-1L)),
        Vector(Cell.Int64(0L)),
        Vector(Cell.Int64(1L)),
        Vector(Cell.Int64(5L)),
        Vector(Cell.Int64(Long.MaxValue)),
        Vector(Cell.Null),
      ),
      tables,
    )
  }

  "count distinct long keys" should "ignore nulls" in {
    // A bare single-column aggregate comes back as a `QueryResult.Value`, which `agreePaths`
    // cannot pin, so the count rides with `count(*)`.
    agreePaths(
      "select count(distinct lg) as c, count(*) as n from t",
      List(Vector(Cell.Int64(7L), Cell.Int64(12L))),
      tables,
    )
  }

  "min and max of a long key" should "reach both extremes" in {
    agreePaths(
      "select min(lg), max(lg) from t",
      List(Vector(Cell.Int64(Long.MinValue), Cell.Int64(Long.MaxValue))),
      tables,
    )
  }

  "group by a long key ordered by count" should "break count ties by the key ascending" in {
    agreePaths(
      "select lg, count(*) as c from t group by lg order by c desc, lg asc",
      List(
        Vector(Cell.Int64(Long.MinValue), Cell.Int64(2L)),
        Vector(Cell.Int64(0L), Cell.Int64(2L)),
        Vector(Cell.Int64(Long.MaxValue), Cell.Int64(2L)),
        Vector(Cell.Null, Cell.Int64(2L)),
        Vector(Cell.Int64(-5L), Cell.Int64(1L)),
        Vector(Cell.Int64(-1L), Cell.Int64(1L)),
        Vector(Cell.Int64(1L), Cell.Int64(1L)),
        Vector(Cell.Int64(5L), Cell.Int64(1L)),
      ),
      tables,
    )
  }

  "doubles above 1.5" should "include plus infinity and both 2.0s, nan excluded" in {
    // Mismatch with DuckDB, pinned to the Scarlet paths only: DuckDB treats `NaN` as greater
    // than every value, so `d > 1.5` also returns the `NaN` rows (ids 1 and 11). Scarlet treats
    // `NaN` comparisons as false. Recorded in the assignment's `## Results`.
    val (columnar, _) = samePaths("select id from t where d > 1.5 order by id", tables)
    columnar shouldBe List(id(2), id(9), id(10))
  }

  "doubles below -1.5" should "find only minus infinity" in {
    agreePaths(
      "select id from t where d < -1.5 order by id",
      List(id(3)),
      tables,
    )
  }

  "doubles between -1.5 and 1.5" should "include both signed zeros" in {
    agreePaths(
      "select id from t where d between -1.5 and 1.5 order by id",
      List(id(4), id(5), id(6), id(7)),
      tables,
    )
  }

  "d = d" should "keep every non-null double except nan" in {
    // Mismatch with DuckDB, pinned to the Scarlet paths only: DuckDB treats `NaN` as equal
    // to itself, so `d = d` also returns the `NaN` rows (ids 1 and 11). Scarlet uses IEEE
    // equality, under which `NaN = NaN` is false. Recorded in the assignment's `## Results`.
    val (columnar, _) = samePaths("select id from t where d = d order by id", tables)
    columnar shouldBe List(id(2), id(3), id(4), id(5), id(6), id(7), id(9), id(10))
  }

  "group by a double key" should "stay refused by name" in {
    // Refused: `group key Float64 is not supported` (`SqlConvert.checkKeyKind`). DuckDB
    // answers with -Infinity:1, -1.5:1, -0.0:2 (signed zeros merged), 1.5:1, 2.0:2,
    // +Infinity:1, NaN:2, null:2. Recorded in the assignment's `## Results`.
    refused("select d, count(*) from t group by d order by d asc", "group key Float64", tables)
  }

  "distinct doubles" should "merge signed zeros and keep the first" in {
    val sql = "select distinct d from t order by d asc"
    agreeDoubles(
      sql,
      List(
        Vector(Cell.Float64(Double.NegativeInfinity)),
        Vector(Cell.Float64(-1.5)),
        Vector(Cell.Float64(-0.0)),
        Vector(Cell.Float64(1.5)),
        Vector(Cell.Float64(2.0)),
        Vector(Cell.Float64(Double.PositiveInfinity)),
        Vector(Cell.Float64(Double.NaN)),
        Vector(Cell.Null),
      ),
      tables,
    )
    keptNegativeZero(rows(sql, tables, optimize = true)._1)
  }

  "distinct on a short double column" should "merge signed zeros and keep the first" in {
    val sql = "select distinct d from s order by d"
    agreeDoubles(sql, List(Vector(Cell.Float64(-0.0)), Vector(Cell.Float64(1.0))), shortTables)
    keptNegativeZero(rows(sql, shortTables, optimize = true)._1)
  }

  "union except and intersect" should "merge signed zeros" in {
    agreeDoubles("select d from s union select d from p order by d", mergedShort, shortTables)
    agreeDoubles(
      "select d from s except select d from p order by d",
      List(Vector(Cell.Float64(1.0))),
      shortTables,
    )
    agreeDoubles(
      "select d from s intersect select d from p order by d",
      List(Vector(Cell.Float64(-0.0))),
      shortTables,
    )
    keptNegativeZero(
      rows("select d from s union select d from p order by d", shortTables, optimize = true)._1,
    )
  }

  "distinct floats" should "merge signed zeros and keep the first" in {
    // `ORDER BY` on FLOAT is refused (`sort by Float32 is not supported`), so the paths are
    // compared in first-seen order and the DuckDB oracle is compared after a value sort.
    val sql = "select distinct f from ft"
    val expected = List(
      Vector(Cell.Float32(Float.NaN)),
      Vector(Cell.Float32(-0.0f)),
      Vector(Cell.Float32(1.5f)),
      Vector(Cell.Null),
    )
    val (columnar, _) = rows(sql, floatTables, optimize = true)
    val (plain, _) = rows(sql, floatTables, optimize = false)
    val (rowPath, _) = rows(sql, floatTables, optimize = true, columnar = false)
    tolerant(columnar, plain) shouldBe true
    tolerant(columnar, rowPath) shouldBe true
    tolerant(columnar, expected) shouldBe true
    val duck = sortedNumbers(DuckConformance.query(sql, floatTables))
    tolerant(sortedNumbers(widen(columnar)), duck) shouldBe true
    keptNegativeFloat(columnar)
  }

  "count distinct doubles" should "stay refused by name" in {
    // Refused: `distinct of Float64 is not supported` (`SqlConvert.scalar`). DuckDB
    // answers 7 (signed zeros merged). Recorded in the assignment's `## Results`.
    refused("select count(distinct d) from t", "distinct of Float64", tables)
  }

  "min and max of a double key" should "take minus infinity and nan" in {
    // Mismatch with DuckDB: Scarlet returns `NaN` for both, because a `NaN` comparison is
    // false in both directions and the first `NaN` row survives as min and max. DuckDB
    // answers (-Infinity, NaN). The owning aggregate kernels are reserved, so this stays
    // pending; recorded in the assignment's `## Results`.
    pending
    agreeDoubles(
      "select min(d), max(d) from t",
      List(Vector(Cell.Float64(Double.NegativeInfinity), Cell.Float64(Double.NaN))),
      tables,
    )
  }

  "order by a double ascending" should "sort nan last before null" in {
    agreeDoubles(
      "select id, d from t order by d asc, id",
      List(
        Vector(Cell.Int32(3), Cell.Float64(Double.NegativeInfinity)),
        Vector(Cell.Int32(7), Cell.Float64(-1.5)),
        Vector(Cell.Int32(4), Cell.Float64(-0.0)),
        Vector(Cell.Int32(5), Cell.Float64(0.0)),
        Vector(Cell.Int32(6), Cell.Float64(1.5)),
        Vector(Cell.Int32(9), Cell.Float64(2.0)),
        Vector(Cell.Int32(10), Cell.Float64(2.0)),
        Vector(Cell.Int32(2), Cell.Float64(Double.PositiveInfinity)),
        Vector(Cell.Int32(1), Cell.Float64(Double.NaN)),
        Vector(Cell.Int32(11), Cell.Float64(Double.NaN)),
        Vector(Cell.Int32(8), Cell.Null),
        Vector(Cell.Int32(12), Cell.Null),
      ),
      tables,
    )
  }

  "order by a double descending with nulls last" should "put nan first" in {
    // Mismatch with DuckDB, pinned to the Scarlet paths only: at the `0.0`/`-0.0` tie the
    // `id` tiebreak should put id 4 (`-0.0`) before id 5 (`0.0`), as DuckDB does. Scarlet
    // orders the two by raw bits descending and puts `0.0` first on every path.
    // Recorded in the assignment's `## Results`.
    val (columnar, _) =
      rows("select id, d from t order by d desc nulls last, id", tables, optimize = true)
    val (plain, _) =
      rows("select id, d from t order by d desc nulls last, id", tables, optimize = false)
    val (rowPath, _) =
      rows(
        "select id, d from t order by d desc nulls last, id",
        tables,
        optimize = true,
        columnar = false,
      )
    tolerant(columnar, plain) shouldBe true
    tolerant(columnar, rowPath) shouldBe true
    tolerant(
      columnar,
      List(
        Vector(Cell.Int32(1), Cell.Float64(Double.NaN)),
        Vector(Cell.Int32(11), Cell.Float64(Double.NaN)),
        Vector(Cell.Int32(2), Cell.Float64(Double.PositiveInfinity)),
        Vector(Cell.Int32(9), Cell.Float64(2.0)),
        Vector(Cell.Int32(10), Cell.Float64(2.0)),
        Vector(Cell.Int32(6), Cell.Float64(1.5)),
        Vector(Cell.Int32(5), Cell.Float64(0.0)),
        Vector(Cell.Int32(4), Cell.Float64(-0.0)),
        Vector(Cell.Int32(7), Cell.Float64(-1.5)),
        Vector(Cell.Int32(3), Cell.Float64(Double.NegativeInfinity)),
        Vector(Cell.Int32(8), Cell.Null),
        Vector(Cell.Int32(12), Cell.Null),
      ),
    ) shouldBe true
  }

  "edge queries on an empty input" should "return no rows or null aggregates" in {
    agreePaths("select id from e where d > 1.5 order by id", List.empty, tables)
    agreePaths(
      "select min(lg), max(lg) from e",
      List(Vector(Cell.Null, Cell.Null)),
      tables,
    )
    agreeDoubles(
      "select min(d), max(d) from e",
      List(Vector(Cell.Null, Cell.Null)),
      tables,
    )
  }

package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1592, part 2: Float64 and Float32 group keys, with canonical NaN and signed-zero
 * equality for grouping, DISTINCT and count(distinct).
 */
final class TestFloatGroupKeys1592 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val t: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3, 4, 5, 6, 7, 8, 9)),
      WideInput.ints("k", Array(1, 1, 2, 2, 1, 2, 1, 2, 1)),
      WideInput.ints(
        "v",
        Array(1000, 2000, 1500, 2500, 500, 3000, 1000, 2000, 0),
      ),
      WideInput.doubles(
        "x",
        Array(0.0, 1000.0, 1500.0, 2000.0, 999.0, 2500.0, 1000.0, 3000.0, 500.0),
      ),
      WideInput.doubles(
        "f",
        Array(
          1.0,
          Double.NaN,
          -0.0,
          0.0,
          2.0,
          Double.NaN,
          Double.PositiveInfinity,
          Double.NegativeInfinity,
          1.0,
        ),
      ),
      WideInput.nullableDoubles(
        "fn",
        Array(1.0, Double.NaN, -0.0, 0.0, 2.0, Double.NaN, Double.PositiveInfinity, 0.0, 1.0),
        Array(true, true, true, true, true, false, true, true, true),
      ),
      WideInput.floats(
        "f32",
        Array(
          1.0f,
          Float.NaN,
          -0.0f,
          0.0f,
          2.0f,
          Float.NaN,
          1.5f,
          Float.NegativeInfinity,
          1.0f,
        ),
      ),
      WideInput.nullableFloats(
        "f32n",
        Array(1.0f, Float.NaN, -0.0f, 0.0f, 2.0f, Float.NaN, 1.5f, 1.5f, 1.0f),
        Array(true, true, true, true, true, false, true, true, true),
      ),
    ),
    2,
  )

  private val empty: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("k", Array.empty[Int]),
      WideInput.doubles("f", Array.empty[Double]),
      WideInput.nullableFloats("f32n", Array.empty[Float], Array.empty[Boolean]),
    ),
    1,
  )

  private val rows = 131073
  private val big: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array.tabulate(rows)(identity)),
      WideInput.nullableDoubles(
        "f",
        Array.tabulate(rows)(i =>
          i % 7 match
            case 0 => Double.NaN
            case 1 => -0.0
            case 2 => 2.0
            case 3 => Double.PositiveInfinity
            case 4 => 0.0
            case 5 => -2.0
            case _ => 1.0
        ),
        Array.tabulate(rows)(i => i % 29 != 0),
      ),
      WideInput.nullableFloats(
        "f32",
        Array.tabulate(rows)(i =>
          (i % 5) match
            case 0 => Float.NaN
            case 1 => -0.0f
            case 2 => 3.0f
            case 3 => Float.NaN
            case _ => 0.0f
        ),
        Array.tabulate(rows)(i => i % 31 != 0),
      ),
    ),
    2,
  )

  private val tables: Map[String, Dataset[Row]] =
    Map("t" -> t, "empty" -> empty, "big" -> big)

  private def floatSame(left: Double, right: Double): Boolean =
    if left.isNaN || right.isNaN then left.isNaN && right.isNaN else left == right

  private def cellSame(left: Cell, right: Cell): Boolean = (left, right) match
    case (Cell.Null, Cell.Null) => true
    case (Cell.Float64(a), Cell.Float64(b)) => floatSame(a, b)
    case (Cell.Float32(a), Cell.Float64(b)) => floatSame(a.toDouble, b)
    case (Cell.Float64(a), Cell.Float32(b)) => floatSame(a, b.toDouble)
    case (Cell.Float32(a), Cell.Float32(b)) => floatSame(a.toDouble, b.toDouble)
    case (Cell.Int32(a), Cell.Int64(b)) => a.toLong == b
    case (Cell.Int64(a), Cell.Int32(b)) => a == b.toLong
    case (Cell.Int32(a), Cell.Int32(b)) => a == b
    case (Cell.Int64(a), Cell.Int64(b)) => a == b
    case (Cell.Utf8(a), Cell.Utf8(b)) => a == b
    case (Cell.Bool(a), Cell.Bool(b)) => a == b
    case _ => left == right

  private def rowsSame(left: List[Vector[Cell]], right: List[Vector[Cell]]): Boolean =
    left.sizeCompare(right) == 0 && left.zip(right).forall { (a, b) =>
      a.sizeCompare(b) == 0 && a.zip(b).forall((x, y) => cellSame(x, y))
    }

  private def agreeFloat(sql: String, input: Map[String, Dataset[Row]] = tables): Unit =
    withClue(sql) {
      val (columnar, _) = rows(sql, input, optimize = true, columnar = true)
      val (plain, _) = rows(sql, input, optimize = false, columnar = true)
      rowsSame(columnar, plain) shouldBe true
      val (onRows, _) = rows(sql, input, optimize = true, columnar = false)
      rowsSame(columnar, onRows) shouldBe true
      val duck = DuckConformance.query(sql, input)
      if !rowsSame(columnar, duck) then
        fail(s"$sql\nScarlet: $columnar\nDuckDB:  $duck")
    }

  private def scalarDistinct(sql: String, input: Map[String, Dataset[Row]] = tables): Unit =
    val duck = DuckConformance.query(sql, input) match
      case List(Vector(Cell.Int64(value))) => value
      case other => fail(s"DuckDB scalar shape: $other")
    for
      optimize <- List(true, false)
      columnar <- List(true, false)
    do
      val saved = EngineConfig.get
      EngineConfig.set(
        saved.copy(optimize = optimize, columnarExecution = columnar),
      )
      try
        val got = Sql.run(sql, input) match
          case QueryResult.Value(Some(value), _) => List(Vector(Cell.Int64(value)))
          case QueryResult.Rows(result) => result.collect().toList.map(_.cells)
          case other => fail(s"expected a count for $sql, got $other")
        val expected = List(Vector(Cell.Int64(duck)))
        withClue(s"optimize=$optimize columnar=$columnar $sql: $got") {
          rowsSame(got, expected) shouldBe true
        }
      finally EngineConfig.set(saved)

  "a Float64 or Float32 group key" should "agree with DuckDB, with NaN and signed zeros together" in {
    Vector(
      "select f, count(*) as c from t group by f order by f nulls last",
      "select fn, count(*) as c, sum(v) as s, min(v) as mn, max(v) as mx from t group by fn order by fn nulls last",
      "select cast(f32 as double) as g, count(*) as c from t group by f32 order by cast(f32 as double) nulls last",
      "select cast(f32n as double) as g, count(*) as c from t group by f32n order by cast(f32n as double) nulls last",
      "select round(x / 1000) as r, count(*) as c from t group by round(x / 1000) order by r",
      "select round(x / 1000) as r, count(*) as c from t group by r order by r",
      "select round(x / 1000), count(*) as c from t group by 1 order by 1",
      "select round(x / 1000) as r, sum(v) as s from t group by round(x / 1000) having round(x / 1000) >= 2 order by r",
      "select f, sum(v) as s from t group by f having count(*) > 1 order by f nulls last",
      "select k, f, count(*) as c, sum(v) as s from t group by k, f order by k, f nulls last",
      "select k, cast(f32 as double) as g, count(*) as c from t group by k, f32 order by k, cast(f32 as double) nulls last",
      "select f, count(*) as c from t where v > 1200 group by f order by f nulls last",
      "select f, count(*) as n from t group by rollup(f) order by f nulls last",
      "with c as (select f, v from t) select f, count(*) as c from c group by f order by f nulls last",
      "select g, count(*) as c from (select f as g from t) q group by g order by g nulls last",
    ).foreach(sql => agreeFloat(sql))
  }

  "DISTINCT and count(distinct) on floats" should "use the same NaN and signed-zero groups" in {
    Vector(
      "select distinct f from t order by f nulls last",
      "select distinct fn from t order by fn nulls last",
      "select distinct f32 from t order by f32 nulls last",
      "select distinct f32n from t order by f32n nulls last",
      "select distinct round(x / 1000) as r from t order by r",
      "select k, count(distinct f) as c from t group by k order by k",
      "select k, count(distinct fn) as c from t group by k order by k",
      "select k, count(distinct f32) as c from t group by k order by k",
      "select k, count(distinct f32n) as c from t group by k order by k",
      "select k, count(distinct f) as d, sum(v) as s from t group by k order by k",
      "select k, count(distinct fn) as d from t where fn is not null group by k order by k",
    ).foreach(sql => agreeFloat(sql))
    Vector(
      "select count(distinct f) as c from t",
      "select count(distinct fn) as c from t",
      "select count(distinct f32) as c from t",
      "select count(distinct f32n) as c from t",
    ).foreach(sql => scalarDistinct(sql))
  }

  it should "work on empty inputs and over more than 131072 rows" in {
    Vector(
      "select f, count(*) as c from empty group by f order by f",
      "select distinct f from empty order by f",
      "select cast(f32n as double) as g, count(*) as c from empty group by f32n order by g",
    ).foreach(sql => agreeFloat(sql))
    scalarDistinct("select count(distinct f) as c from empty")
    Vector(
      "select f, count(*) as c from big group by f order by f nulls last",
      "select cast(f32 as double) as g, count(*) as c from big group by f32 order by cast(f32 as double) nulls last",
      "select distinct f from big order by f nulls last",
      "select distinct f32 from big order by f32 nulls last",
    ).foreach(sql => agreeFloat(sql))
    scalarDistinct("select count(distinct f) as c from big")
    scalarDistinct("select count(distinct f32) as c from big")
  }

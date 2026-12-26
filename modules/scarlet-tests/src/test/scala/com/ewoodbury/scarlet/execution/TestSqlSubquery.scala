package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}
import com.ewoodbury.scarlet.support.Check

/** Correlated aggregates, IN, NOT IN, and NOT EXISTS through both paths. */
class TestSqlSubquery extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  "the subquery slices" should "match the row fold" in {
    SubquerySlice.failures() shouldBe Nil
  }

  "a correlated comparison" should "keep the rows the fold keeps" in {
    val cases = List(
      Compare(">", "min", least, (cost, bound) => cost > bound),
      Compare(">=", "min", least, (cost, bound) => cost >= bound),
      Compare("<", "min", least, (cost, bound) => cost < bound),
      Compare("<=", "min", least, (cost, bound) => cost <= bound),
      Compare("=", "min", least, (cost, bound) => Check.same(cost, bound)),
      Compare("<>", "min", least, (cost, bound) => !Check.same(cost, bound)),
      Compare("=", "max", greatest, (cost, bound) => Check.same(cost, bound)),
      Compare("=", "sum", summed, (cost, bound) => Check.same(cost, bound)),
    )
    cases.foreach { compare =>
      supplyCount(compare.sql) shouldBe fold(compare)
    }
  }

  "a null aggregate" should "not match the comparison" in {
    nullCount(nullMinSql) shouldBe 1L
  }

  "an exists inequality" should "match the row path with nulls and duplicates" in {
    val side = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3, 4, 5)),
        WideInput.nullableInts(
          "v",
          Array(10, 0, 20, 30, 0),
          Array(true, true, true, true, false),
        ),
      ),
      2,
    )
    val line = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array(1, 1, 2, 2, 3, 3, 5)),
        WideInput.nullableInts(
          "v",
          Array(11, 12, 0, 0, 20, 0, 1),
          Array(true, true, true, true, true, false, true),
        ),
      ),
      2,
    )
    val tables = Map("side" -> side, "line" -> line)
    ids(
      "select id from side where exists (select 1 from line where line.k = side.id and line.v <> side.v)",
      tables,
    ) shouldBe Vector(1)
    ids(
      "select id from side where not exists (select 1 from line where line.k = side.id and line.v <> side.v)",
      tables,
    ) shouldBe Vector(2, 3, 4, 5)
  }

  "not in" should "match nothing when a later inner key is null" in {
    ids(notInSql, Map("side" -> outerIds(), "keys" -> poisonIds())) shouldBe Vector.empty[Int]
  }

  "not in" should "keep the complement when the inner key has no null" in {
    ids(notInSql, Map("side" -> outerIds(), "keys" -> cleanIds())) shouldBe Vector(3)
  }

  "in" should "ignore a later null inner key" in {
    ids(inSql, Map("side" -> outerIds(), "keys" -> poisonIds())) shouldBe Vector(1, 2)
  }

  "two in keys" should "keep an id that matches the correlated n" in {
    ids(
      """select id from side where id in (
        |select n from keys where keys.k = side.id)""".stripMargin,
      Map("side" -> outerIds(), "keys" -> twoKeys()),
    ) shouldBe Vector(1, 2)
  }

  "a nested in" should "keep the ids the inner list keeps" in {
    ids(
      """select id from side where id in (
        |select id from keys where id in (select id from other))""".stripMargin,
      Map("side" -> outerIds(), "keys" -> cleanIds(), "other" -> cleanIds()),
    ) shouldBe Vector(1, 2)
  }

  "a scalar inside an in" should "keep the ids equal to that one value" in {
    val tables = Map("side" -> outerIds(), "keys" -> cleanIds(), "other" -> cleanIds())
    ids(
      """select id from side where id in (
        |select id from keys where id = (select max(id) from other))""".stripMargin,
      tables,
    ) shouldBe Vector(2)
    ids(
      """select id from side where id in (
        |select (select id from other where id = 2) from keys)""".stripMargin,
      tables + ("other" -> nullableIds(Vector(Some(2)))),
    ) shouldBe Vector(2)
  }

  "a nested outer column" should "name the pattern" in {
    refused(
      """select id from side where id in (
          |select id from keys
          |where id in (select id from other where other.id = side.id))""".stripMargin,
      "nested",
      Map("side" -> outerIds(), "keys" -> cleanIds(), "other" -> cleanIds()),
    )
  }

  private val supplyRows: Vector[(Int, Long)] =
    Vector((1, 10L), (1, 30L), (2, 9L), (2, 4L), (3, 8L), (3, 20L))

  private val offerRows: Vector[(Int, Long)] =
    Vector((1, 10L), (1, 40L), (2, 4L), (2, 9L), (3, 8L), (3, 12L), (4, 1L))

  private val nullMinSql: String =
    """select count(*) from line where quantity = (
      |select min(quantity) from hist where hist.part = line.part)""".stripMargin

  private val notInSql: String =
    "select id from side where id not in (select id from keys)"

  private val inSql: String =
    "select id from side where id in (select id from keys)"

  private final case class Compare(
      op: String,
      agg: String,
      reduce: Vector[Long] => Long,
      predicate: (Long, Long) => Boolean,
  ):
    def sql: String =
      s"""select count(*) from supply where cost $op (
         |select $agg(cost) from offer where offer.part = supply.part)""".stripMargin

  private def least(values: Vector[Long]): Long =
    extreme(values, (value, best) => value < best)

  private def greatest(values: Vector[Long]): Long =
    extreme(values, (value, best) => value > best)

  private def summed(values: Vector[Long]): Long =
    values.foldLeft(0L)((total, value) => total + value)

  private def extreme(values: Vector[Long], better: (Long, Long) => Boolean): Long =
    val iterator = values.iterator
    if !iterator.hasNext then throw new IllegalArgumentException("empty aggregate")
    val seed = iterator.next()
    iterator.foldLeft(seed)((best, value) => if better(value, best) then value else best)

  private def fold(compare: Compare): Long =
    val grouped = offerRows.groupBy { case (part, _) => part }
    supplyRows.foldLeft(0L) { case (total, (part, cost)) =>
      val values = grouped.getOrElse(part, Vector.empty[(Int, Long)]).map { case (_, value) =>
        value
      }
      if values.nonEmpty && compare.predicate(cost, compare.reduce(values)) then total + 1L
      else total
    }

  private def supplyCount(sql: String): Long =
    val tables = Map("supply" -> TpchSlice.supply(), "offer" -> TpchSlice.offers())
    val columnar = value(sql, tables, columnar = true)
    val rows = value(sql, tables, columnar = false)
    columnar shouldBe rows
    columnar

  private def ids(sql: String, tables: Map[String, Dataset[Row]]): Vector[Int] =
    val columnar = listed(sql, tables, columnar = true)
    val rows = listed(sql, tables, columnar = false)
    columnar shouldBe rows
    columnar

  private def value(
      sql: String,
      tables: Map[String, Dataset[Row]],
      columnar: Boolean,
  ): Long =
    EngineConfig.set(base.copy(columnarExecution = columnar))
    Sql.run(sql, tables) match
      case QueryResult.Value(Some(result), rows) =>
        val plan = rows.plan
        if columnar then PhysicalPlanner.lower(plan).isEmpty shouldBe false
        result
      case QueryResult.Value(None, _) => fail(s"expected a value: $sql")
      case QueryResult.Rows(_) => fail(s"expected a value: $sql")

  private def listed(
      sql: String,
      tables: Map[String, Dataset[Row]],
      columnar: Boolean,
  ): Vector[Int] =
    EngineConfig.set(base.copy(columnarExecution = columnar))
    Sql.run(sql, tables) match
      case QueryResult.Rows(found) =>
        if columnar then PhysicalPlanner.lower(found.plan).isEmpty shouldBe false
        found.collect().toVector.map(intOf).sorted
      case QueryResult.Value(Some(_), _) => fail(s"expected rows: $sql")

      case QueryResult.Value(None, _) => fail("expected a scalar value")
  private def intOf(row: Row): Int = row.cells.headOption match
    case Some(Cell.Int32(value)) => value
    case _ => throw new IllegalArgumentException("expected an int column")

  private def outerIds(): Dataset[Row] =
    nullableIds(Vector(Some(1), None, Some(3), Some(2)))

  private def poisonIds(): Dataset[Row] =
    nullableIds(Vector(Some(1), None, Some(2), Some(2)))

  private def cleanIds(): Dataset[Row] =
    nullableIds(Vector(Some(1), Some(2), Some(1), Some(2)))

  private def twoKeys(): Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("n", Array(1, 2, 1, 2)),
        WideInput.ints("k", Array(1, 1, 2, 2)),
      ),
      2,
    )

  private def nullableIds(values: Vector[Option[Int]]): Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts(
          "id",
          values.map(_.getOrElse(0)).toArray,
          values.map(_.isDefined).toArray,
        ),
      ),
      2,
    )

  private def nullCount(sql: String): Long =
    val tables = Map("line" -> nullLines(), "hist" -> nullHist())
    val columnar = value(sql, tables, columnar = true)
    val rows = value(sql, tables, columnar = false)
    columnar shouldBe rows
    columnar

  private def nullLines(): Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("part", Array(1, 1, 2, 2)),
        WideInput.ints("quantity", Array(7, 3, 4, 9)),
      ),
      2,
    )

  private def nullHist(): Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("part", Array(1, 2, 1, 1)),
        WideInput.nullableInts(
          "quantity",
          Array(7, 0, 3, 8),
          Array(true, false, true, true),
        ),
      ),
      2,
    )

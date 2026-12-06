package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}
import com.ewoodbury.scarlet.support.Check

/** Correlated aggregates, IN, NOT IN, and NOT EXISTS through both paths. */
class TestSqlSubquery extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val original = ScarletConf.get
  private val base = original.copy(
    columnarExecution = true,
    columnarBatchSize = 4,
    threadPoolSize = 2,
    defaultShufflePartitions = 2,
    spillEnabled = false,
  )

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    ScarletConf.set(base)

  override def afterEach(): Unit =
    ScarletConf.set(original)
    ()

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

  "not in" should "match nothing when a later inner key is null" in {
    ids(notInSql, Map("side" -> outerIds(), "keys" -> poisonIds())) shouldBe Vector.empty[Int]
  }

  "not in" should "keep the complement when the inner key has no null" in {
    ids(notInSql, Map("side" -> outerIds(), "keys" -> cleanIds())) shouldBe Vector(3)
  }

  "in" should "ignore a later null inner key" in {
    ids(inSql, Map("side" -> outerIds(), "keys" -> poisonIds())) shouldBe Vector(1, 2)
  }

  "two in keys" should "name the pattern" in {
    val thrown = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run(
        """select id from side where id in (
          |select n from keys where keys.k = side.id)""".stripMargin,
        Map("side" -> outerIds(), "keys" -> twoKeys()),
      )
    }
    thrown.getMessage should include("in needs one key")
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
    val thrown = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run(
        """select id from side where id in (
          |select id from keys
          |where id in (select id from other where other.id = side.id))""".stripMargin,
        Map("side" -> outerIds(), "keys" -> cleanIds(), "other" -> cleanIds()),
      )
    }
    thrown.getMessage should include("nested")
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

  private def ids(sql: String, tables: Map[String, DistCollection[WideRow]]): Vector[Int] =
    val columnar = listed(sql, tables, columnar = true)
    val rows = listed(sql, tables, columnar = false)
    columnar shouldBe rows
    columnar

  private def value(
      sql: String,
      tables: Map[String, DistCollection[WideRow]],
      columnar: Boolean,
  ): Long =
    ScarletConf.set(base.copy(columnarExecution = columnar))
    Sql.run(sql, tables) match
      case SqlResult.Value(result, plan) =>
        if columnar then ColumnarPlanner.lower(plan).isEmpty shouldBe false
        result
      case SqlResult.Rows(_) => fail(s"expected a value: $sql")

  private def listed(
      sql: String,
      tables: Map[String, DistCollection[WideRow]],
      columnar: Boolean,
  ): Vector[Int] =
    ScarletConf.set(base.copy(columnarExecution = columnar))
    Sql.run(sql, tables) match
      case SqlResult.Rows(found) =>
        if columnar then ColumnarPlanner.lower(found.plan).isEmpty shouldBe false
        found.collect().toVector.map(intOf).sorted
      case SqlResult.Value(_, _) => fail(s"expected rows: $sql")

  private def intOf(row: WideRow): Int = row.cells.headOption match
    case Some(Cell.Int32(value)) => value
    case _ => throw new IllegalArgumentException("expected an int column")

  private def outerIds(): DistCollection[WideRow] =
    nullableIds(Vector(Some(1), None, Some(3), Some(2)))

  private def poisonIds(): DistCollection[WideRow] =
    nullableIds(Vector(Some(1), None, Some(2), Some(2)))

  private def cleanIds(): DistCollection[WideRow] =
    nullableIds(Vector(Some(1), Some(2), Some(1), Some(2)))

  private def twoKeys(): DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.ints("n", Array(1, 2, 1, 2)),
        WideInput.ints("k", Array(1, 1, 2, 2)),
      ),
      2,
    )

  private def nullableIds(values: Vector[Option[Int]]): DistCollection[WideRow] =
    DistCollection.ofColumns(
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

  private def nullLines(): DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.ints("part", Array(1, 1, 2, 2)),
        WideInput.ints("quantity", Array(7, 3, 4, 9)),
      ),
      2,
    )

  private def nullHist(): DistCollection[WideRow] =
    DistCollection.ofColumns(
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

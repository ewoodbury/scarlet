package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/**
 * `(a, b) IN` matches when both keys equal one pair. A null in either inner key makes `NOT IN`
 * match nothing. The null outer pair is off row 0.
 */
class TestSqlMultiIn extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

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

  "a pair list" should "keep a row when both keys match one pair" in {
    pairs(
      "select a, b from t where (a, b) in ((1, 10), (3, 30)) order by a",
      Map("t" -> outer),
    ) shouldBe Vector((1, 10), (3, 30))
    pairs(
      "select a, b from t where (a, b) not in ((1, 10), (9, 90)) order by a",
      Map("t" -> outer),
    ) shouldBe Vector((2, 20), (3, 30))
  }

  "a null listed key" should "make not in match nothing" in {
    pairs(
      "select a, b from t where (a, b) in ((1, 10), (3, null)) order by a",
      Map("t" -> outer),
    ) shouldBe Vector((1, 10))
    pairs(
      "select a, b from t where (a, b) not in ((1, 10), (3, null)) order by a",
      Map("t" -> outer),
    ) shouldBe Vector.empty[(Int, Int)]
  }

  "a pair subquery" should "match on both keys" in {
    val tables = Map("t" -> outer, "u" -> inner)
    pairs(
      "select a, b from t where (a, b) in (select x, y from u) order by a",
      tables,
    ) shouldBe Vector((1, 10), (3, 30))
    pairs(
      "select a, b from t where (a, b) not in (select x, y from u where x <> 1) order by a",
      tables,
    ) shouldBe Vector((1, 10), (2, 20))
  }

  "a pair not in" should "keep extra columns and repeated misses" in {
    val wide = DistCollection.ofColumns(
      Vector(
        WideInput.ints("a", Array(1, 2, 2)),
        WideInput.ints("b", Array(10, 20, 20)),
        WideInput.ints("c", Array(7, 8, 9)),
      ),
      2,
    )
    val rows = listed(
      """select a, b, c from t
        |where (a, b) not in (select x, y from u)
        |order by c""".stripMargin,
      Map("t" -> wide, "u" -> inner),
      columnar = true,
    )
    val plain = listed(
      """select a, b, c from t
        |where (a, b) not in (select x, y from u)
        |order by c""".stripMargin,
      Map("t" -> wide, "u" -> inner),
      columnar = false,
    )
    val expected = Vector(
      Vector(Cell.Int32(2), Cell.Int32(20), Cell.Int32(8)),
      Vector(Cell.Int32(2), Cell.Int32(20), Cell.Int32(9)),
    )
    rows shouldBe expected
    plain shouldBe expected
  }

  "a null inner key" should "make a pair not in match nothing" in {
    pairs(
      "select a, b from t where (a, b) not in (select x, y from u) order by a",
      Map("t" -> outer, "u" -> innerNull),
    ) shouldBe Vector.empty[(Int, Int)]
    pairs(
      "select a, b from t where (a, b) in (select x, y from u) order by a",
      Map("t" -> outer, "u" -> innerNull),
    ) shouldBe Vector((1, 10))
  }

  private def outer: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.nullableInts("a", Array(1, 0, 2, 3), Array(true, false, true, true)),
        WideInput.nullableInts("b", Array(10, 0, 20, 30), Array(true, false, true, true)),
      ),
      2,
    )

  private def inner: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.ints("x", Array(1, 3, 1)),
        WideInput.ints("y", Array(10, 30, 10)),
      ),
      2,
    )

  private def innerNull: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.ints("x", Array(1, 3, 4)),
        WideInput.nullableInts("y", Array(10, 0, 40), Array(true, false, true)),
      ),
      2,
    )

  private def pairs(
      sql: String,
      tables: Map[String, DistCollection[WideRow]],
  ): Vector[(Int, Int)] =
    val columnar = cells(sql, tables, columnar = true)
    val rows = cells(sql, tables, columnar = false)
    columnar.map(pairOf) shouldBe rows.map(pairOf)
    columnar.map(pairOf).sortBy(_._1)

  private def listed(
      sql: String,
      tables: Map[String, DistCollection[WideRow]],
      columnar: Boolean,
  ): Vector[Vector[Cell]] =
    cells(sql, tables, columnar)

  private def cells(
      sql: String,
      tables: Map[String, DistCollection[WideRow]],
      columnar: Boolean,
  ): Vector[Vector[Cell]] =
    ScarletConf.set(base.copy(columnarExecution = columnar))
    Sql.run(sql, tables) match
      case SqlResult.Rows(found) =>
        val shape = ColumnarPlanner.lower(found.plan).map(_.shape).getOrElse("none")
        if columnar then shape should not be "none"
        found.collect().toVector.map(_.cells)
      case SqlResult.Value(_, _) => fail(s"expected rows: $sql")

  private def pairOf(cells: Vector[Cell]): (Int, Int) = cells match
    case Vector(Cell.Int32(a), Cell.Int32(b)) => (a, b)
    case other => fail(s"expected two ints, found $other")

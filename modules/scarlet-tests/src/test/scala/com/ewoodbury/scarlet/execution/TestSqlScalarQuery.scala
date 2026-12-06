package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/**
 * An uncorrelated scalar runs once. Zero rows are null. Two or more rows fail the query. It may
 * sit in the select list, on one side of a compare, or as a `BETWEEN` bound.
 */
class TestSqlScalarQuery extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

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

  "a scalar in the select list" should "repeat the one value, including a null outer row" in {
    rows(
      "select id, (select max(n) from u) as top from t order by id",
      tables,
    ) shouldBe List(
      Vector(Cell.Int32(2), Cell.Int64(4L)),
      Vector(Cell.Int32(4), Cell.Int64(4L)),
      Vector(Cell.Null, Cell.Int64(4L)),
    )
  }

  "a scalar compare" should "keep the outer row that matches the one value" in {
    rows(
      """select id, case when id = (select n from u where n = 4) then 1 else 0 end as hit
        |from t order by id""".stripMargin,
      tables,
    ) shouldBe List(
      Vector(Cell.Int32(2), Cell.Int32(0)),
      Vector(Cell.Int32(4), Cell.Int32(1)),
      Vector(Cell.Null, Cell.Int32(0)),
    )
    rows(
      "select id from t where id = (select n from u where n = 4) order by id",
      tables,
    ) shouldBe List(Vector(Cell.Int32(4)))
  }

  "zero scalar rows" should "be null and match neither side" in {
    rows(
      "select id, (select n from u where n = 9) as hit from t order by id",
      tables,
    ) shouldBe List(
      Vector(Cell.Int32(2), Cell.Null),
      Vector(Cell.Int32(4), Cell.Null),
      Vector(Cell.Null, Cell.Null),
    )
    rows(
      "select id from t where id = (select n from u where n = 9) order by id",
      tables,
    ) shouldBe List.empty[Vector[Cell]]
    rows(
      """select id from t
        |where id between (select n from u where n = 9) and 3
        |order by id""".stripMargin,
      tables,
    ) shouldBe List.empty[Vector[Cell]]
  }

  "a scalar between bound" should "use the one value on each side" in {
    rows(
      """select id,
        |case when id between (select min(n) from u) and (select max(n) from u)
        |then 1 else 0 end as hit
        |from t order by id""".stripMargin,
      tables,
    ) shouldBe List(
      Vector(Cell.Int32(2), Cell.Int32(1)),
      Vector(Cell.Int32(4), Cell.Int32(1)),
      Vector(Cell.Null, Cell.Int32(0)),
    )
  }

  "two scalar rows" should "fail the query" in {
    val thrown = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run("select (select n from u) as n from t", tables)
    }
    thrown.getMessage should include("more than one row")
  }

  private def tables: Map[String, DistCollection[WideRow]] =
    Map(
      "t" -> DistCollection.ofColumns(
        Vector(
          WideInput.nullableInts("id", Array(2, 0, 4), Array(true, false, true)),
        ),
        2,
      ),
      "u" -> DistCollection.ofColumns(
        Vector(WideInput.ints("n", Array(2, 4))),
        2,
      ),
    )

  private def rows(
      sql: String,
      input: Map[String, DistCollection[WideRow]],
  ): List[Vector[Cell]] =
    val columnar = listed(sql, input, columnar = true)
    val plain = listed(sql, input, columnar = false)
    columnar shouldBe plain
    columnar

  private def listed(
      sql: String,
      input: Map[String, DistCollection[WideRow]],
      columnar: Boolean,
  ): List[Vector[Cell]] =
    ScarletConf.set(base.copy(columnarExecution = columnar))
    Sql.run(sql, input) match
      case SqlResult.Rows(found) =>
        val shape = ColumnarPlanner.lower(found.plan).map(_.shape).getOrElse("none")
        if columnar then shape should not be "none"
        found.collect().toList.map(_.cells)
      case SqlResult.Value(_, _) => fail(s"expected rows: $sql")

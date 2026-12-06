package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.Sql

/**
 * SQL UNION ALL of compatible selects lowers onto ColumnStage. Results match optimize off, the row
 * path, and a small DuckDB oracle. UNION distinct still names the node.
 */
class TestSqlUnionAll extends AnyFlatSpec with BeforeAndAfterEach with SqlQueryCheck:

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

  "a union all" should "keep both sides and lower" in {
    val sql = "select id from left_ids union all select id from right_ids order by id"
    val expected = List(
      Vector(Cell.Int32(1)),
      Vector(Cell.Int32(2)),
      Vector(Cell.Int32(3)),
      Vector(Cell.Int32(4)),
    )
    val shape = agreePaths(sql, expected, tables)
    shape should include("Union")
    shape should include("WideSort")
  }

  "a union all of renamed columns" should "use the first arm's names" in {
    val sql = "select id as n from left_ids union all select id from right_ids order by n"
    val (columnar, shape) = rows(sql, tables, optimize = true)
    val (plain, _) = rows(sql, tables, optimize = false)
    columnar shouldBe List(
      Vector(Cell.Int32(1)),
      Vector(Cell.Int32(2)),
      Vector(Cell.Int32(3)),
      Vector(Cell.Int32(4)),
    )
    columnar shouldBe plain
    sameRows(columnar, DuckConformance.query(sql, tables, Set.empty)) shouldBe true
    shape should include("Union")
  }

  "three union all arms" should "keep every row" in {
    val sql =
      """select id from left_ids
        |union all select id from right_ids
        |union all select id from left_ids
        |order by id""".stripMargin
    val (columnar, _) = rows(sql, tables, optimize = true)
    val (plain, _) = rows(sql, tables, optimize = false)
    columnar shouldBe List(
      Vector(Cell.Int32(1)),
      Vector(Cell.Int32(1)),
      Vector(Cell.Int32(2)),
      Vector(Cell.Int32(3)),
      Vector(Cell.Int32(3)),
      Vector(Cell.Int32(4)),
    )
    columnar shouldBe plain
    sameRows(columnar, DuckConformance.query(sql, tables, Set.empty)) shouldBe true
  }

  "a union all with a limit" should "keep the first ordered rows" in {
    val sql = "select id from left_ids union all select id from right_ids order by id limit 2"
    val (columnar, shape) = rows(sql, tables, optimize = true)
    columnar shouldBe List(Vector(Cell.Int32(1)), Vector(Cell.Int32(2)))
    sameRows(columnar, DuckConformance.query(sql, tables, Set.empty)) shouldBe true
    shape should include("WideLimit")
    shape should include("Union")
  }

  "a union all with an empty arm" should "keep the other side" in {
    val sql = "select id from left_ids union all select id from empty_ids order by id"
    val input = tables ++ emptyIds
    val (columnar, shape) = rows(sql, input, optimize = true)
    val (plain, _) = rows(sql, input, optimize = false)
    columnar shouldBe List(Vector(Cell.Int32(1)), Vector(Cell.Int32(3)))
    columnar shouldBe plain
    sameRows(columnar, DuckConformance.query(sql, input, Set.empty)) shouldBe true
    shape should include("Union")
  }

  "a union all of partitioned scans" should "keep every row" in {
    val sql = "select id from split_left union all select id from split_right order by id"
    agreePaths(
      sql,
      List(
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(2)),
        Vector(Cell.Int32(3)),
        Vector(Cell.Int32(4)),
        Vector(Cell.Int32(5)),
        Vector(Cell.Int32(6)),
      ),
      split,
    ) should include("Union")
  }

  "a union" should "keep each value once" in {
    val sql = "select id from left_ids union select id from left_ids order by id"
    val shape = agreePaths(sql, List(Vector(Cell.Int32(1)), Vector(Cell.Int32(3))), tables)
    shape should include("WideDistinct")
    shape should include("Union")
  }

  "a union of overlapping arms" should "keep each value once" in {
    val sql = "select id from left_ids union select id from both_ids order by id"
    val input = tables ++ both
    val (columnar, shape) = rows(sql, input, optimize = true)
    val (plain, _) = rows(sql, input, optimize = false)
    columnar shouldBe List(
      Vector(Cell.Int32(1)),
      Vector(Cell.Int32(2)),
      Vector(Cell.Int32(3)),
    )
    columnar shouldBe plain
    sameRows(columnar, DuckConformance.query(sql, input, Set.empty)) shouldBe true
    shape should include("WideDistinct")
  }

  "a union of nulls" should "keep one null" in {
    val sql = "select id from nullable_ids union select id from nullable_ids order by id"
    val (columnar, _) = rows(sql, nullable, optimize = true)
    val (plain, _) = rows(sql, nullable, optimize = false)
    columnar shouldBe List(Vector(Cell.Int32(1)), Vector(Cell.Null))
    columnar shouldBe plain
    sameRows(columnar, DuckConformance.query(sql, nullable, Set.empty)) shouldBe true
  }

  "a union all of different kinds" should "be refused" in {
    val thrown = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run(
        "select id from left_ids union all select name from names",
        tables ++ names,
      )
    }
    thrown.getMessage should include("kind")
  }

  private def tables: Map[String, DistCollection[WideRow]] =
    Map(
      "left_ids" -> DistCollection.ofColumns(
        Vector(WideInput.ints("id", Array(1, 3))),
        1,
      ),
      "right_ids" -> DistCollection.ofColumns(
        Vector(WideInput.ints("id", Array(2, 4))),
        1,
      ),
    )

  private def names: Map[String, DistCollection[WideRow]] =
    Map(
      "names" -> DistCollection.ofColumns(
        Vector(WideInput.strings("name", Array("a", "b"))),
        1,
      ),
    )

  private def emptyIds: Map[String, DistCollection[WideRow]] =
    Map(
      "empty_ids" -> DistCollection.ofColumns(
        Vector(WideInput.ints("id", Array.empty[Int])),
        1,
      ),
    )

  private def split: Map[String, DistCollection[WideRow]] =
    Map(
      "split_left" -> DistCollection.ofColumns(
        Vector(WideInput.ints("id", Array(1, 3, 5))),
        2,
      ),
      "split_right" -> DistCollection.ofColumns(
        Vector(WideInput.ints("id", Array(2, 4, 6))),
        2,
      ),
    )

  private def both: Map[String, DistCollection[WideRow]] =
    Map(
      "both_ids" -> DistCollection.ofColumns(
        Vector(WideInput.ints("id", Array(1, 2))),
        1,
      ),
    )

  private def nullable: Map[String, DistCollection[WideRow]] =
    Map(
      "nullable_ids" -> DistCollection.ofColumns(
        Vector(WideInput.nullableInts("id", Array(1, 0), Array(true, false))),
        1,
      ),
    )

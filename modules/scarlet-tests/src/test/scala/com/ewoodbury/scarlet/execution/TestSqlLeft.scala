package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/**
 * SQL LEFT and RIGHT on both paths. Results match optimize off, the row path, and a small DuckDB
 * oracle. A negative count drops that many units from the other end. A non-string or a non-integer
 * count names the kind.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals", "org.wartremover.warts.IsInstanceOf"))
class TestSqlLeft extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val original = ScarletConf.get
  private val base = original.copy(
    columnarExecution = true,
    columnarBatchSize = 4,
    threadPoolSize = 2,
    defaultShufflePartitions = 2,
    spillEnabled = false,
    sqlRel = true,
  )

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    ScarletConf.set(base)

  override def afterEach(): Unit =
    ScarletConf.set(original)
    ()

  "left and right" should "take a count from each end, including a negative and a null" in {
    val sql = "select k, left(w, n) as l, right(w, n) as r from ends order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("he"), Cell.Utf8("lo")),
      Vector(Cell.Int32(2), Cell.Utf8(""), Cell.Utf8("")),
      Vector(Cell.Int32(3), Cell.Utf8("hello"), Cell.Utf8("hello")),
      Vector(Cell.Int32(4), Cell.Utf8("hell"), Cell.Utf8("ello")),
      Vector(Cell.Int32(5), Cell.Null, Cell.Null),
      Vector(Cell.Int32(6), Cell.Null, Cell.Null),
      Vector(Cell.Int32(7), Cell.Utf8(""), Cell.Utf8("")),
      Vector(Cell.Int32(8), Cell.Utf8("str"), Cell.Utf8("aße")),
    )
    check(sql, expected)
  }

  "a long count" should "cut the same way as an int count" in {
    val sql = "select k, left(w, n) as l, right(w, n) as r from long_ends order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("he"), Cell.Utf8("lo")),
      Vector(Cell.Int32(2), Cell.Utf8("hell"), Cell.Utf8("ello")),
    )
    check(sql, expected, longEnds)
  }

  "a folded literal" should "left and right in the select list" in {
    val sql =
      "select k, left('hello', 2) as l, right('hello', -1) as r, left('hello', NULL) as missing from ends"
    val (columnar, _) = rows(sql, ends, optimize = true)
    columnar
      .map(row => (row.lift(1), row.lift(2), row.lift(3)))
      .distinct shouldBe List((Some(Cell.Utf8("he")), Some(Cell.Utf8("ello")), Some(Cell.Null)))
    sameRows(columnar, DuckConformance.query(sql, ends, Set.empty)) shouldBe true
  }

  "a bad argument" should "name the kind or the function" in {
    refused("select left(k, 2) from ends", "left of Int32 is not supported")
    refused("select right(w, w) from ends", "right count of Utf8 is not supported")
    refused("select left(w) from ends", "Function is not supported")
  }

  private def check(
      sql: String,
      expected: List[Vector[Cell]],
      input: Map[String, DistCollection[WideRow]] = ends,
  ): Unit =
    val (columnar, shape) = rows(sql, input, optimize = true)
    val (plain, _) = rows(sql, input, optimize = false)
    val (rowPath, _) = rows(sql, input, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, input, Set.empty)) shouldBe true
    shape should include("WideCompute")

  private def rows(
      sql: String,
      input: Map[String, DistCollection[WideRow]],
      optimize: Boolean,
      columnar: Boolean = true,
  ): (List[Vector[Cell]], String) =
    ScarletConf.set(base.copy(optimize = optimize, columnarExecution = columnar))
    Sql.run(sql, input) match
      case SqlResult.Rows(result) =>
        val lowered = ColumnarPlanner.lower(result.plan).map(_.shape).getOrElse("none")
        (result.collect().toList.map(_.cells), lowered)
      case SqlResult.Value(_, _) => fail("expected rows")

  private def refused(sql: String, node: String): Unit =
    val thrown = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run(sql, ends)
    }
    thrown.getMessage should include(node)

  private def sameRows(left: List[Vector[Cell]], right: List[Vector[Cell]]): Boolean =
    left.sizeCompare(right) == 0 && left.zip(right).forall((a, b) => sameRow(a, b))

  private def sameRow(left: Vector[Cell], right: Vector[Cell]): Boolean =
    left.sizeCompare(right) == 0 && left.zip(right).forall((a, b) => sameCell(a, b))

  private def sameCell(left: Cell, right: Cell): Boolean = (left, right) match
    case (Cell.Null, Cell.Null) => true
    case (Cell.Utf8(a), Cell.Utf8(b)) => a == b
    case _ => left == right

  private def ends: Map[String, DistCollection[WideRow]] =
    Map(
      "ends" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4, 5, 6, 7, 8)),
          WideInput.nullableStrings(
            "w",
            Array("hello", "hello", "hello", "hello", "", "hello", "", "straße"),
            Array(true, true, true, true, false, true, true, true),
          ),
          WideInput.nullableInts(
            "n",
            Array(2, 0, 10, -1, 2, 0, 2, 3),
            Array(true, true, true, true, true, false, true, true),
          ),
        ),
        2,
      ),
    )

  private def longEnds: Map[String, DistCollection[WideRow]] =
    Map(
      "long_ends" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2)),
          WideInput.strings("w", Array("hello", "hello")),
          WideInput.longs("n", Array(2L, -1L)),
        ),
        2,
      ),
    )

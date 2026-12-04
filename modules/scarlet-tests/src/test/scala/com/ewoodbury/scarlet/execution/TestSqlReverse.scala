package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/**
 * SQL REVERSE on both paths. Results match optimize off, the row path, and a small DuckDB oracle.
 * The reverse is by Unicode grapheme cluster, so a combining mark stays with its base. A null
 * string is null. A non-string argument names the kind.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals", "org.wartremover.warts.IsInstanceOf"))
class TestSqlReverse extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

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

  "reverse" should "reverse a string, including empty, a combining mark, and a null" in {
    val sql = "select k, reverse(w) as r from flipped order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("olleh")),
      Vector(Cell.Int32(2), Cell.Utf8("")),
      Vector(Cell.Int32(3), Cell.Null),
      Vector(Cell.Int32(4), Cell.Utf8("eßarts")),
      Vector(Cell.Int32(5), Cell.Utf8("e\u0301")),
      Vector(Cell.Int32(6), Cell.Utf8("ba\u0301")),
    )
    check(sql, expected)
  }

  "a folded literal" should "reverse in the select list" in {
    val sql =
      "select k, reverse('hello') as r, reverse('e\u0301') as combining, reverse(NULL) as missing from flipped"
    val (columnar, _) = rows(sql, flipped, optimize = true)
    columnar
      .map(row => (row.lift(1), row.lift(2), row.lift(3)))
      .distinct shouldBe List(
      (Some(Cell.Utf8("olleh")), Some(Cell.Utf8("e\u0301")), Some(Cell.Null)),
    )
    sameRows(columnar, DuckConformance.query(sql, flipped, Set.empty)) shouldBe true
  }

  "a bad argument" should "name the kind or the function" in {
    refused("select reverse(k) from flipped", "reverse of Int32 is not supported")
    refused("select reverse(w, w) from flipped", "Function is not supported")
  }

  private def check(
      sql: String,
      expected: List[Vector[Cell]],
      input: Map[String, DistCollection[WideRow]] = flipped,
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
      val _ = Sql.run(sql, flipped)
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

  private def flipped: Map[String, DistCollection[WideRow]] =
    Map(
      "flipped" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4, 5, 6)),
          WideInput.nullableStrings(
            "w",
            Array("hello", "", "", "straße", "e\u0301", "a\u0301b"),
            Array(true, true, false, true, true, true),
          ),
        ),
        2,
      ),
    )

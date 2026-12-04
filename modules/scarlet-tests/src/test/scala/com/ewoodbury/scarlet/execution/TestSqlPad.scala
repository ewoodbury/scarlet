package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/**
 * SQL LPAD and RPAD on both paths. Results match optimize off, the row path, and a small DuckDB
 * oracle. Width is Unicode code points. A non-positive width is empty. A longer string is
 * truncated to that many leading code points on both sides. An empty pad is an error only when
 * padding is needed. A null side is null. A non-string or a non-int width names the kind.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals", "org.wartremover.warts.IsInstanceOf"))
class TestSqlPad extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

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

  "lpad and rpad" should "pad or truncate, including a non-positive width and a null" in {
    val sql = "select k, lpad(w, n, p) as l, rpad(w, n, p) as r from pads order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("xxxhi"), Cell.Utf8("hixxx")),
      Vector(Cell.Int32(2), Cell.Utf8("h"), Cell.Utf8("h")),
      Vector(Cell.Int32(3), Cell.Utf8("hel"), Cell.Utf8("hel")),
      Vector(Cell.Int32(4), Cell.Utf8(""), Cell.Utf8("")),
      Vector(Cell.Int32(5), Cell.Utf8(""), Cell.Utf8("")),
      Vector(Cell.Int32(6), Cell.Null, Cell.Null),
      Vector(Cell.Int32(7), Cell.Null, Cell.Null),
      Vector(Cell.Int32(8), Cell.Null, Cell.Null),
      Vector(Cell.Int32(9), Cell.Utf8("ababhi"), Cell.Utf8("hiabab")),
      Vector(Cell.Int32(10), Cell.Utf8("..straße"), Cell.Utf8("straße..")),
      Vector(Cell.Int32(11), Cell.Utf8(".\u0065\u0301"), Cell.Utf8("\u0065\u0301.")),
      Vector(Cell.Int32(12), Cell.Utf8("..\uD83D\uDE00"), Cell.Utf8("\uD83D\uDE00..")),
    )
    check(sql, expected)
  }

  "an empty pad" should "leave a string that already meets the width" in {
    val sql = "select lpad('hello', 5, '') as l, lpad('hello', 3, '') as t from pads"
    val (columnar, _) = rows(sql, pads, optimize = true)
    columnar
      .map(row => (row.lift(0), row.lift(1)))
      .distinct shouldBe List((Some(Cell.Utf8("hello")), Some(Cell.Utf8("hel"))))
    sameRows(columnar, DuckConformance.query(sql, pads, Set.empty)) shouldBe true
  }

  "a folded literal" should "lpad and rpad in the select list" in {
    val sql =
      "select k, lpad('hi', 5, 'x') as l, rpad('hello', 3, 'x') as t, lpad('hi', NULL, 'x') as missing from pads"
    val (columnar, _) = rows(sql, pads, optimize = true)
    columnar
      .map(row => (row.lift(1), row.lift(2), row.lift(3)))
      .distinct shouldBe List((Some(Cell.Utf8("xxxhi")), Some(Cell.Utf8("hel")), Some(Cell.Null)))
    sameRows(columnar, DuckConformance.query(sql, pads, Set.empty)) shouldBe true
  }

  "a bad argument" should "name the kind, the count, the padding, or the function" in {
    refused("select lpad(k, n, p) from pads", "lpad of Int32 is not supported")
    refused("select rpad(w, w, p) from pads", "rpad count of Utf8 is not supported")
    refused("select lpad(w, n) from pads", "Function is not supported")
    refused("select lpad(w, c, p) from long_pads", "lpad count of Int64 is not supported")
    refused("select lpad('hi', 5, '') from pads", "Insufficient padding in LPAD")
    refused("select rpad('hi', 5, '') from pads", "Insufficient padding in RPAD")
  }

  private def check(
      sql: String,
      expected: List[Vector[Cell]],
      input: Map[String, DistCollection[WideRow]] = pads,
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
      Sql.run(sql, pads ++ longPads) match
        case SqlResult.Rows(result) =>
          val _ = result.collect()
        case SqlResult.Value(_, _) => fail("expected rows")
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

  private def pads: Map[String, DistCollection[WideRow]] =
    Map(
      "pads" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12)),
          WideInput.nullableStrings(
            "w",
            Array(
              "hi",
              "hi",
              "hello",
              "hi",
              "hi",
              "",
              "hi",
              "hi",
              "hi",
              "straße",
              "e\u0301",
              "\uD83D\uDE00",
            ),
            Array(true, true, true, true, true, false, true, true, true, true, true, true),
          ),
          WideInput.nullableInts(
            "n",
            Array(5, 1, 3, 0, -1, 5, 0, 5, 6, 8, 3, 3),
            Array(true, true, true, true, true, true, false, true, true, true, true, true),
          ),
          WideInput.nullableStrings(
            "p",
            Array("x", "x", "x", "x", "x", "x", "x", "", "ab", ".", ".", "."),
            Array(true, true, true, true, true, true, true, false, true, true, true, true),
          ),
        ),
        2,
      ),
    )

  private def longPads: Map[String, DistCollection[WideRow]] =
    Map(
      "long_pads" -> DistCollection.ofColumns(
        Vector(
          WideInput.strings("w", Array("hi")),
          WideInput.longs("c", Array(5L)),
          WideInput.strings("p", Array("x")),
        ),
        1,
      ),
    )

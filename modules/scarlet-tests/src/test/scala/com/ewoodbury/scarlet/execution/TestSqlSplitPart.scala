package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/**
 * SQL SPLIT_PART on both paths. Results match optimize off, the row path, and a small DuckDB
 * oracle. The index is 1-based. Zero or an out-of-range index is empty, and a negative index
 * counts from the end. An empty delimiter splits by Unicode code point. A bigint index is
 * accepted. A null side is null. A two-argument call, a non-string text or delimiter, or a decimal
 * index is refused.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals", "org.wartremover.warts.IsInstanceOf"))
class TestSqlSplitPart extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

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

  "split_part" should "take a 1-based part, count from the end, and treat a missing or empty index as empty" in {
    val sql = "select k, split_part(w, d, n) as p from parts order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("a")),
      Vector(Cell.Int32(2), Cell.Utf8("b")),
      Vector(Cell.Int32(3), Cell.Utf8("c")),
      Vector(Cell.Int32(4), Cell.Utf8("")),
      Vector(Cell.Int32(5), Cell.Utf8("")),
      Vector(Cell.Int32(6), Cell.Utf8("c")),
      Vector(Cell.Int32(7), Cell.Utf8("")),
      Vector(Cell.Int32(8), Cell.Utf8("")),
      Vector(Cell.Int32(9), Cell.Utf8("")),
      Vector(Cell.Int32(10), Cell.Utf8("a")),
      Vector(Cell.Int32(11), Cell.Utf8("")),
      Vector(Cell.Int32(12), Cell.Utf8("")),
      Vector(Cell.Int32(13), Cell.Utf8("b")),
      Vector(Cell.Int32(14), Cell.Utf8("\u0301")),
      Vector(Cell.Int32(15), Cell.Utf8("\uD83D\uDE00")),
      Vector(Cell.Int32(16), Cell.Null),
      Vector(Cell.Int32(17), Cell.Null),
      Vector(Cell.Int32(18), Cell.Null),
      Vector(Cell.Int32(19), Cell.Utf8("")),
      Vector(Cell.Int32(20), Cell.Utf8("stra")),
      Vector(Cell.Int32(21), Cell.Utf8("b")),
      Vector(Cell.Int32(22), Cell.Utf8("o")),
    )
    check(sql, expected)
  }

  "a bigint index" should "select the same part as an int32 index, including a huge out-of-range value" in {
    val sql = "select k, split_part(w, d, b) as p from parts order by k"
    val (columnar, _) = rows(sql, parts, optimize = true)
    columnar shouldBe List(
      Vector(Cell.Int32(1), Cell.Utf8("a")),
      Vector(Cell.Int32(2), Cell.Utf8("b")),
      Vector(Cell.Int32(3), Cell.Utf8("c")),
      Vector(Cell.Int32(4), Cell.Utf8("")),
      Vector(Cell.Int32(5), Cell.Utf8("")),
      Vector(Cell.Int32(6), Cell.Utf8("c")),
      Vector(Cell.Int32(7), Cell.Utf8("")),
      Vector(Cell.Int32(8), Cell.Utf8("")),
      Vector(Cell.Int32(9), Cell.Utf8("")),
      Vector(Cell.Int32(10), Cell.Utf8("a")),
      Vector(Cell.Int32(11), Cell.Utf8("")),
      Vector(Cell.Int32(12), Cell.Utf8("")),
      Vector(Cell.Int32(13), Cell.Utf8("b")),
      Vector(Cell.Int32(14), Cell.Utf8("\u0301")),
      Vector(Cell.Int32(15), Cell.Utf8("\uD83D\uDE00")),
      Vector(Cell.Int32(16), Cell.Null),
      Vector(Cell.Int32(17), Cell.Null),
      Vector(Cell.Int32(18), Cell.Null),
      Vector(Cell.Int32(19), Cell.Utf8("")),
      Vector(Cell.Int32(20), Cell.Utf8("stra")),
      Vector(Cell.Int32(21), Cell.Utf8("b")),
      Vector(Cell.Int32(22), Cell.Utf8("")),
    )
    sameRows(columnar, DuckConformance.query(sql, parts, Set.empty)) shouldBe true
  }

  "a folded literal" should "split_part in the select list" in {
    val sql =
      "select k, split_part('a-b-c', '-', 2) as mid, split_part('a-b-c', '-', -1) as last, split_part('abc', '', 1) as first, split_part('a-b', '-', NULL) as missing from parts"
    val (columnar, _) = rows(sql, parts, optimize = true)
    columnar
      .map(row => (row.lift(1), row.lift(2), row.lift(3), row.lift(4)))
      .distinct shouldBe List(
      (Some(Cell.Utf8("b")), Some(Cell.Utf8("c")), Some(Cell.Utf8("a")), Some(Cell.Null)),
    )
    sameRows(columnar, DuckConformance.query(sql, parts, Set.empty)) shouldBe true
  }

  "a bad argument" should "name the kind or the function" in {
    refused("select split_part(k, d, n) from parts", "split_part of Int32 is not supported")
    refused("select split_part(w, k, n) from parts", "split_part of Int32 is not supported")
    refused("select split_part(w, d, 1.0) from parts", "split_part count of")
    refused("select split_part(w, d) from parts", "Function is not supported")
  }

  private def check(
      sql: String,
      expected: List[Vector[Cell]],
      input: Map[String, DistCollection[WideRow]] = parts,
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
      Sql.run(sql, parts) match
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
    case (Cell.Int32(a), Cell.Int32(b)) => a == b
    case (Cell.Int64(a), Cell.Int64(b)) => a == b
    case (Cell.Utf8(a), Cell.Utf8(b)) => a == b
    case _ => left == right

  private def parts: Map[String, DistCollection[WideRow]] =
    Map(
      "parts" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints(
            "k",
            Array(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22),
          ),
          WideInput.nullableStrings(
            "w",
            Array(
              "a-b-c",
              "a-b-c",
              "a-b-c",
              "a-b-c",
              "a-b-c",
              "a-b-c",
              "a-b-c",
              "a--b",
              "aaa",
              "aaa",
              "-a-",
              "-a-",
              "abc",
              "e\u0301x",
              "\uD83D\uDE00x",
              "",
              "a-b",
              "a-b",
              "",
              "stra\u00dfe-x",
              "a||b||c",
              "hello",
            ),
            Array(
              true, true, true, true, true, true, true, true, true, true, true, true, true, true,
              true, false, true, true, true, true, true, true,
            ),
          ),
          WideInput.nullableStrings(
            "d",
            Array(
              "-",
              "-",
              "-",
              "-",
              "-",
              "-",
              "-",
              "-",
              "aa",
              "aa",
              "-",
              "-",
              "",
              "",
              "",
              "-",
              "",
              "-",
              "-",
              "\u00df",
              "||",
              "l",
            ),
            Array(
              true, true, true, true, true, true, true, true, true, true, true, true, true, true,
              true, true, false, true, true, true, true, true,
            ),
          ),
          WideInput.nullableInts(
            "n",
            Array(1, 2, 3, 4, 0, -1, -4, 2, 1, 2, 1, 3, 2, 2, 1, 1, 1, 0, 1, 1, 2, -1),
            Array(
              true, true, true, true, true, true, true, true, true, true, true, true, true, true,
              true, true, true, false, true, true, true, true,
            ),
          ),
          WideInput.nullableLongs(
            "b",
            Array(1L, 2L, 3L, 4L, 0L, -1L, -4L, 2L, 1L, 2L, 1L, 3L, 2L, 2L, 1L, 1L, 1L, 0L, 1L, 1L,
              2L, 10000000000L),
            Array(
              true, true, true, true, true, true, true, true, true, true, true, true, true, true,
              true, true, true, false, true, true, true, true,
            ),
          ),
        ),
        4,
      ),
    )

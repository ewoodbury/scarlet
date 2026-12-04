package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/**
 * SQL REPEAT on both paths. Results match optimize off, the row path, and a small DuckDB oracle. A
 * non-positive count is empty. A result longer than Int.MaxValue UTF-16 units names the count. A
 * null string or a null count is null. A non-string or a non-integer count names the kind.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals", "org.wartremover.warts.IsInstanceOf"))
class TestSqlRepeat extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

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

  "repeat" should "concatenate a count, including zero, a negative, and a null" in {
    val sql = "select k, repeat(w, n) as r from repeats order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("ababab")),
      Vector(Cell.Int32(2), Cell.Utf8("")),
      Vector(Cell.Int32(3), Cell.Utf8("")),
      Vector(Cell.Int32(4), Cell.Utf8("")),
      Vector(Cell.Int32(5), Cell.Null),
      Vector(Cell.Int32(6), Cell.Null),
      Vector(Cell.Int32(7), Cell.Utf8("ßß")),
      Vector(Cell.Int32(8), Cell.Utf8("hello")),
    )
    check(sql, expected)
  }

  "a long count" should "repeat the same way as an int count" in {
    val sql = "select k, repeat(w, n) as r from long_repeats order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("ababab")),
      Vector(Cell.Int32(2), Cell.Utf8("")),
    )
    check(sql, expected, longRepeats)
  }

  "a folded literal" should "repeat in the select list" in {
    val sql =
      "select k, repeat('ab', 3) as r, repeat('ab', 0) as empty, repeat('ab', NULL) as missing from repeats"
    val (columnar, _) = rows(sql, repeats, optimize = true)
    columnar
      .map(row => (row.lift(1), row.lift(2), row.lift(3)))
      .distinct shouldBe List((Some(Cell.Utf8("ababab")), Some(Cell.Utf8("")), Some(Cell.Null)))
    sameRows(columnar, DuckConformance.query(sql, repeats, Set.empty)) shouldBe true
  }

  "a bad argument" should "name the kind, the count, or the function" in {
    refused("select repeat(k, 2) from repeats", "repeat of Int32 is not supported")
    refused("select repeat(w, w) from repeats", "repeat count of Utf8 is not supported")
    refused("select repeat(w) from repeats", "Function is not supported")
    refused("select repeat('ab', 2147483647) from repeats", "repeat count of 2147483647")
  }

  private def check(
      sql: String,
      expected: List[Vector[Cell]],
      input: Map[String, DistCollection[WideRow]] = repeats,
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
      Sql.run(sql, repeats) match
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

  private def repeats: Map[String, DistCollection[WideRow]] =
    Map(
      "repeats" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4, 5, 6, 7, 8)),
          WideInput.nullableStrings(
            "w",
            Array("ab", "ab", "ab", "", "", "ab", "ß", "hello"),
            Array(true, true, true, true, false, true, true, true),
          ),
          WideInput.nullableInts(
            "n",
            Array(3, 0, -1, 3, 2, 0, 2, 1),
            Array(true, true, true, true, true, false, true, true),
          ),
        ),
        2,
      ),
    )

  private def longRepeats: Map[String, DistCollection[WideRow]] =
    Map(
      "long_repeats" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2)),
          WideInput.strings("w", Array("ab", "ab")),
          WideInput.longs("n", Array(3L, -1L)),
        ),
        2,
      ),
    )

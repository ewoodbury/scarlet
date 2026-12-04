package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/**
 * SQL STARTS_WITH and ENDS_WITH on both paths. Results match optimize off, the row path, and a
 * small DuckDB oracle. PREFIX and SUFFIX are aliases. The match is case-sensitive. An empty
 * pattern is true. A wildcard character is literal. A null side is null. A non-string argument
 * names the kind.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals", "org.wartremover.warts.IsInstanceOf"))
class TestSqlStarts extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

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

  "starts_with and ends_with" should "match a prefix or a suffix, including empty, a null, and a literal wildcard" in {
    val sql =
      "select k, starts_with(w, p) as s, ends_with(w, f) as e from affixes order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Bool(true), Cell.Bool(true)),
      Vector(Cell.Int32(2), Cell.Bool(false), Cell.Bool(false)),
      Vector(Cell.Int32(3), Cell.Bool(true), Cell.Bool(true)),
      Vector(Cell.Int32(4), Cell.Bool(false), Cell.Bool(false)),
      Vector(Cell.Int32(5), Cell.Null, Cell.Null),
      Vector(Cell.Int32(6), Cell.Null, Cell.Null),
      Vector(Cell.Int32(7), Cell.Bool(true), Cell.Bool(true)),
      Vector(Cell.Int32(8), Cell.Bool(false), Cell.Bool(false)),
    )
    check(sql, expected)
  }

  "prefix and suffix" should "match the same rows as starts_with and ends_with" in {
    val sql =
      "select k, prefix(w, p) as s, suffix(w, f) as e from affixes order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Bool(true), Cell.Bool(true)),
      Vector(Cell.Int32(2), Cell.Bool(false), Cell.Bool(false)),
      Vector(Cell.Int32(3), Cell.Bool(true), Cell.Bool(true)),
      Vector(Cell.Int32(4), Cell.Bool(false), Cell.Bool(false)),
      Vector(Cell.Int32(5), Cell.Null, Cell.Null),
      Vector(Cell.Int32(6), Cell.Null, Cell.Null),
      Vector(Cell.Int32(7), Cell.Bool(true), Cell.Bool(true)),
      Vector(Cell.Int32(8), Cell.Bool(false), Cell.Bool(false)),
    )
    check(sql, expected)
  }

  "a folded literal" should "start and end in the select list" in {
    val sql =
      "select k, starts_with('hello', 'he') as s, ends_with('hello', 'LO') as e, starts_with('hello', NULL) as missing from affixes"
    val (columnar, _) = rows(sql, affixes, optimize = true)
    columnar
      .map(row => (row.lift(1), row.lift(2), row.lift(3)))
      .distinct shouldBe List((Some(Cell.Bool(true)), Some(Cell.Bool(false)), Some(Cell.Null)))
    sameRows(columnar, DuckConformance.query(sql, affixes, Set.empty)) shouldBe true
  }

  "a filter" should "keep the rows that start with the pattern" in {
    val sql = "select k, w from affixes where starts_with(w, 'he') order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("hello")),
      Vector(Cell.Int32(2), Cell.Utf8("hello")),
      Vector(Cell.Int32(3), Cell.Utf8("hello")),
      Vector(Cell.Int32(4), Cell.Utf8("hello")),
      Vector(Cell.Int32(6), Cell.Utf8("hello")),
      Vector(Cell.Int32(8), Cell.Utf8("hello")),
    )
    check(sql, expected)
  }

  "a bad argument" should "name the kind or the function" in {
    refused("select starts_with(k, p) from affixes", "starts_with of Int32 is not supported")
    refused("select ends_with(w, k) from affixes", "ends_with of Int32 is not supported")
    refused("select starts_with(w) from affixes", "Function is not supported")
    refused("select startswith(w, p) from affixes", "Function is not supported")
    refused("select endswith(w, f) from affixes", "Function is not supported")
  }

  private def check(
      sql: String,
      expected: List[Vector[Cell]],
      input: Map[String, DistCollection[WideRow]] = affixes,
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
      val _ = Sql.run(sql, affixes)
    }
    thrown.getMessage should include(node)

  private def sameRows(left: List[Vector[Cell]], right: List[Vector[Cell]]): Boolean =
    left.sizeCompare(right) == 0 && left.zip(right).forall((a, b) => sameRow(a, b))

  private def sameRow(left: Vector[Cell], right: Vector[Cell]): Boolean =
    left.sizeCompare(right) == 0 && left.zip(right).forall((a, b) => sameCell(a, b))

  private def sameCell(left: Cell, right: Cell): Boolean = (left, right) match
    case (Cell.Null, Cell.Null) => true
    case (Cell.Bool(a), Cell.Bool(b)) => a == b
    case (Cell.Utf8(a), Cell.Utf8(b)) => a == b
    case _ => left == right

  private def affixes: Map[String, DistCollection[WideRow]] =
    Map(
      "affixes" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4, 5, 6, 7, 8)),
          WideInput.nullableStrings(
            "w",
            Array("hello", "hello", "hello", "hello", "", "hello", "straße", "hello"),
            Array(true, true, true, true, false, true, true, true),
          ),
          WideInput.nullableStrings(
            "p",
            Array("he", "HE", "", "hello!", "he", "", "str", "%he"),
            Array(true, true, true, true, true, false, true, true),
          ),
          WideInput.nullableStrings(
            "f",
            Array("lo", "LO", "", "xhello", "lo", "", "ße", "lo_"),
            Array(true, true, true, true, true, false, true, true),
          ),
        ),
        2,
      ),
    )

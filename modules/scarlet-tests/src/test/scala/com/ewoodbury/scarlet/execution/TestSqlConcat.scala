package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*

/**
 * SQL CONCAT and || on both paths. Results match optimize off, the row path, and a small DuckDB
 * oracle. CONCAT skips a null argument; || is null if either side is null. A non-string argument
 * names the kind.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals", "org.wartremover.warts.IsInstanceOf"))
class TestSqlConcat extends AnyFlatSpec with Matchers with BeforeAndAfterEach with SqlQueryCheck:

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

  "||" should "join two strings and be null if either side is null" in {
    val sql = "select k, a || b as p, a || 'x' as ax from parts order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("hithere"), Cell.Utf8("hix")),
      Vector(Cell.Int32(2), Cell.Null, Cell.Utf8("hix")),
      Vector(Cell.Int32(3), Cell.Null, Cell.Null),
      Vector(Cell.Int32(4), Cell.Utf8("x"), Cell.Utf8("x")),
      Vector(Cell.Int32(5), Cell.Null, Cell.Null),
    )
    check(sql, expected, parts)
  }

  "concat" should "skip a null argument and be empty when every argument is null" in {
    val sql =
      """select k,
        |  concat(a, b) as ab,
        |  concat(a, 'x') as ax,
        |  concat(a, b, '!') as tagged,
        |  concat(a) as just_a
        |from parts order by k""".stripMargin
    val expected = List(
      Vector(
        Cell.Int32(1),
        Cell.Utf8("hithere"),
        Cell.Utf8("hix"),
        Cell.Utf8("hithere!"),
        Cell.Utf8("hi"),
      ),
      Vector(Cell.Int32(2), Cell.Utf8("hi"), Cell.Utf8("hix"), Cell.Utf8("hi!"), Cell.Utf8("hi")),
      Vector(
        Cell.Int32(3),
        Cell.Utf8("there"),
        Cell.Utf8("x"),
        Cell.Utf8("there!"),
        Cell.Utf8(""),
      ),
      Vector(Cell.Int32(4), Cell.Utf8("x"), Cell.Utf8("x"), Cell.Utf8("x!"), Cell.Utf8("")),
      Vector(Cell.Int32(5), Cell.Utf8(""), Cell.Utf8("x"), Cell.Utf8("!"), Cell.Utf8("")),
    )
    check(sql, expected, parts)
  }

  "a folded literal" should "concat and pipe in the select list" in {
    val sql =
      """select k,
        |  'A' || 'B' as piped,
        |  concat('A', NULL, 'B') as skipped,
        |  concat(NULL, NULL) as empty,
        |  'A' || NULL as missing
        |from parts order by k""".stripMargin
    val (columnar, _) = rows(sql, parts, optimize = true)
    columnar
      .map(row => (row.lift(1), row.lift(2), row.lift(3), row.lift(4)))
      .distinct shouldBe List(
      (Some(Cell.Utf8("AB")), Some(Cell.Utf8("AB")), Some(Cell.Utf8("")), Some(Cell.Null)),
    )
    sameRows(columnar, DuckConformance.query(sql, parts, Set.empty)) shouldBe true
  }

  "an int column" should "name the kind" in {
    refused("select concat(k) from parts", "concat of Int32 is not supported", parts)
    refused("select k || a from parts", "|| of Int32 is not supported", parts)
    refused("select concat() from parts", "Function is not supported", parts)
  }

  private def parts: Map[String, DistCollection[WideRow]] =
    Map(
      "parts" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4, 5)),
          WideInput.nullableStrings(
            "a",
            Array("hi", "hi", "", "", ""),
            Array(true, true, false, true, false),
          ),
          WideInput.nullableStrings(
            "b",
            Array("there", "", "there", "x", ""),
            Array(true, false, true, true, false),
          ),
        ),
        2,
      ),
    )

package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*

/**
 * SQL CONTAINS on both paths. Results match optimize off, the row path, and a small DuckDB oracle.
 * The match is case-sensitive. An empty needle is true. A wildcard character is literal. A null
 * side is null. DuckDB tests use a null column or CAST(NULL AS VARCHAR). A non-string argument
 * names the kind.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals", "org.wartremover.warts.IsInstanceOf"))
class TestSqlContains extends AnyFlatSpec with Matchers with BeforeAndAfterEach with SqlQueryCheck:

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

  "contains" should "match a substring, including empty, a null, and a literal wildcard" in {
    val sql = "select k, contains(w, n) as c from haystacks order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Bool(true)),
      Vector(Cell.Int32(2), Cell.Bool(false)),
      Vector(Cell.Int32(3), Cell.Bool(true)),
      Vector(Cell.Int32(4), Cell.Bool(true)),
      Vector(Cell.Int32(5), Cell.Bool(false)),
      Vector(Cell.Int32(6), Cell.Null),
      Vector(Cell.Int32(7), Cell.Null),
      Vector(Cell.Int32(8), Cell.Bool(true)),
      Vector(Cell.Int32(9), Cell.Bool(true)),
      Vector(Cell.Int32(10), Cell.Bool(false)),
      Vector(Cell.Int32(11), Cell.Bool(true)),
    )
    check(sql, expected, haystacks)
  }

  "a folded literal" should "contains in the select list" in {
    val sql =
      "select k, contains('hello', 'ell') as hit, contains('hello', 'EL') as miss from haystacks"
    val (columnar, _) = rows(sql, haystacks, optimize = true)
    columnar
      .map(row => (row.lift(1), row.lift(2)))
      .distinct shouldBe List((Some(Cell.Bool(true)), Some(Cell.Bool(false))))
    sameRows(columnar, DuckConformance.query(sql, haystacks, Set.empty)) shouldBe true
  }

  "a null value" should "be null without asking DuckDB to bind a bare NULL needle" in {
    val sql = "select k, contains(w, NULL) as c from haystacks order by k"
    val (columnar, _) = rows(sql, haystacks, optimize = true)
    val (plain, _) = rows(sql, haystacks, optimize = false)
    val (rowPath, _) = rows(sql, haystacks, optimize = true, columnar = false)
    columnar.forall(row => row.lift(1).contains(Cell.Null)) shouldBe true
    columnar shouldBe plain
    columnar shouldBe rowPath
  }

  it should "be null for a typed CAST(NULL AS VARCHAR) needle, matching DuckDB" in {
    val sql =
      "select k, contains(w, cast(null as varchar)) as c, " +
        "contains(cast(null as varchar), 'a') as d from haystacks order by k"
    val expected = (1 to 11).toList.map(k => Vector(Cell.Int32(k), Cell.Null, Cell.Null))
    check(sql, expected, haystacks)
  }

  "a filter" should "keep the rows that contain the pattern" in {
    val sql = "select k, w from haystacks where contains(w, 'ell') order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("hello")),
      Vector(Cell.Int32(2), Cell.Utf8("hello")),
      Vector(Cell.Int32(3), Cell.Utf8("hello")),
      Vector(Cell.Int32(4), Cell.Utf8("hello")),
      Vector(Cell.Int32(5), Cell.Utf8("hello")),
      Vector(Cell.Int32(7), Cell.Utf8("hello")),
      Vector(Cell.Int32(10), Cell.Utf8("hello")),
    )
    check(sql, expected, haystacks)
  }

  "a bad argument" should "name the kind or the function" in {
    refused(
      "select contains(k, n) from haystacks",
      "contains of Int32 is not supported",
      haystacks,
    )
    refused(
      "select contains(w, k) from haystacks",
      "contains of Int32 is not supported",
      haystacks,
    )
    refused("select contains(w) from haystacks", "Function is not supported", haystacks)
  }

  private def haystacks: Map[String, DistCollection[WideRow]] =
    Map(
      "haystacks" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11)),
          WideInput.nullableStrings(
            "w",
            Array(
              "hello",
              "hello",
              "hello",
              "hello",
              "hello",
              "",
              "hello",
              "straße",
              "e\u0301x",
              "hello",
              "\uD83D\uDE00x",
            ),
            Array(true, true, true, true, true, false, true, true, true, true, true),
          ),
          WideInput.nullableStrings(
            "n",
            Array(
              "ell",
              "EL",
              "",
              "hello",
              "hello!",
              "ell",
              "",
              "ß",
              "\u0301",
              "%ll",
              "\uD83D\uDE00",
            ),
            Array(true, true, true, true, true, true, false, true, true, true, true),
          ),
        ),
        2,
      ),
    )

package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/**
 * SQL ILIKE and NOT ILIKE on both paths. Both sides are lowered with TextRule, then the existing
 * LIKE compare. Results match optimize off, the row path, and a small DuckDB oracle. ESCAPE still
 * names the node.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals", "org.wartremover.warts.IsInstanceOf"))
class TestSqlIlike extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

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

  "ilike" should "match a mixed-case string and keep a null unknown" in {
    val sql = "select k, w ilike 'a%' as ok from words order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Bool(true)),
      Vector(Cell.Int32(2), Cell.Bool(false)),
      Vector(Cell.Int32(3), Cell.Null),
      Vector(Cell.Int32(4), Cell.Bool(false)),
    )
    check(sql, expected)
  }

  "not ilike" should "be the unlike compare after lowering" in {
    val sql = "select k, w not ilike 'A%' as ok from words order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Bool(false)),
      Vector(Cell.Int32(2), Cell.Bool(true)),
      Vector(Cell.Int32(3), Cell.Null),
      Vector(Cell.Int32(4), Cell.Bool(true)),
    )
    check(sql, expected)
  }

  "ilike" should "use TextRule lower so ß and İ agree with DuckDB" in {
    val sql =
      """select k,
        |  w ilike 'STRASSE' as ss,
        |  w ilike 'STRAẞE' as capital,
        |  w ilike 'i' as dotted,
        |  w ilike 'SS' as letters
        |from glyphs order by k""".stripMargin
    val expected = List(
      Vector(Cell.Int32(1), Cell.Bool(false), Cell.Bool(true), Cell.Bool(false), Cell.Bool(false)),
      Vector(Cell.Int32(2), Cell.Bool(false), Cell.Bool(false), Cell.Bool(true), Cell.Bool(false)),
      Vector(
        Cell.Int32(3),
        Cell.Bool(false),
        Cell.Bool(false),
        Cell.Bool(false),
        Cell.Bool(false),
      ),
      Vector(Cell.Int32(4), Cell.Bool(false), Cell.Bool(true), Cell.Bool(false), Cell.Bool(false)),
    )
    check(sql, expected)
  }

  "or of ilike" should "keep either pattern" in {
    val sql = "select k, w from words where w ilike 'a%' or w ilike '%C' order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("AbC")),
    )
    check(sql, expected)
  }

  "a folded literal" should "ilike in the select list" in {
    val sql = "select k, 'Straße' ilike 'STRAẞE' as ok, 'a' ilike NULL as missing from words"
    val (columnar, _) = rows(sql, words, optimize = true)
    columnar
      .map(row => row.lift(1) -> row.lift(2))
      .distinct shouldBe List((Some(Cell.Bool(true)), Some(Cell.Null)))
    sameRows(columnar, DuckConformance.query(sql, words, Set.empty)) shouldBe true
  }

  "an int column" should "name the kind" in {
    refused("select k ilike '1' from words", "ilike of Int32 is not supported")
  }

  private def check(sql: String, expected: List[Vector[Cell]]): Unit =
    val (columnar, shape) = rows(sql, tables, optimize = true)
    val (plain, _) = rows(sql, tables, optimize = false)
    val (rowPath, _) = rows(sql, tables, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, tables, Set.empty)) shouldBe true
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
      val _ = Sql.run(sql, tables)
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

  private def tables: Map[String, DistCollection[WideRow]] = words ++ glyphs

  private def words: Map[String, DistCollection[WideRow]] =
    Map(
      "words" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4)),
          WideInput.nullableStrings(
            "w",
            Array("AbC", "xyz", "", "straße"),
            Array(true, true, false, true),
          ),
        ),
        2,
      ),
    )

  private def glyphs: Map[String, DistCollection[WideRow]] =
    Map(
      "glyphs" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4)),
          WideInput.strings("w", Array("Straße", "İ", "ß", "STRAẞE")),
        ),
        2,
      ),
    )

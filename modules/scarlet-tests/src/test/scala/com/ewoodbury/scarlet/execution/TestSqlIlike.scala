package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*

/**
 * SQL ILIKE and NOT ILIKE on both paths. Both sides are lowered with TextRule, then the existing
 * LIKE compare. Results match optimize off, the row path, and a small DuckDB oracle. ESCAPE still
 * names the node.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals", "org.wartremover.warts.IsInstanceOf"))
class TestSqlIlike extends AnyFlatSpec with Matchers with BeforeAndAfterEach with SqlQueryCheck:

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
    check(sql, expected, tables)
  }

  "not ilike" should "be the unlike compare after lowering" in {
    val sql = "select k, w not ilike 'A%' as ok from words order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Bool(false)),
      Vector(Cell.Int32(2), Cell.Bool(true)),
      Vector(Cell.Int32(3), Cell.Null),
      Vector(Cell.Int32(4), Cell.Bool(true)),
    )
    check(sql, expected, tables)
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
    check(sql, expected, tables)
  }

  "or of ilike" should "keep either pattern" in {
    val sql = "select k, w from words where w ilike 'a%' or w ilike '%C' order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("AbC")),
    )
    check(sql, expected, tables)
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
    refused("select k ilike '1' from words", "ilike of Int32 is not supported", tables)
  }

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

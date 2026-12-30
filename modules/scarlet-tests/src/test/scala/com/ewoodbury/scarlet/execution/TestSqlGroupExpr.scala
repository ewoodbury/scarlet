package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, HostText, WideInput}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * A group key may be one searched case or the ClickBench host replace.
 *
 * The result may be text. A null chosen arm is a null key, kept as its own group. A null condition
 * takes the else arm. `length` is a group key when that key is selected.
 */
class TestSqlGroupExpr extends AnyFlatSpec with Matchers with SqlBatch:

  "a case alias" should "group an int arm" in {
    val sql =
      """select case when flag = 1 then n else 0 end as k, count(*) as c
        |from hits group by k order by k""".stripMargin
    val tables = Map("hits" -> flags())
    same(sql, tables) shouldBe List(
      Vector(Cell.Int32(0), Cell.Int64(2L)),
      Vector(Cell.Int32(5), Cell.Int64(2L)),
    )
  }

  "a case alias" should "group the published source shape" in {
    val sql =
      """select TraficSourceID, SearchEngineID, AdvEngineID,
        |case when SearchEngineID = 0 and AdvEngineID = 0 then Referer else '' end as Src,
        |URL as Dst, count(*) as PageViews
        |from hits
        |group by TraficSourceID, SearchEngineID, AdvEngineID, Src, Dst
        |order by PageViews desc""".stripMargin
    same(sql, Map("hits" -> sources())) shouldBe List(
      Vector(
        Cell.Int32(1),
        Cell.Int32(0),
        Cell.Int32(0),
        Cell.Utf8("ref"),
        Cell.Utf8("u"),
        Cell.Int64(2L),
      ),
      Vector(
        Cell.Int32(1),
        Cell.Null,
        Cell.Int32(0),
        Cell.Utf8(""),
        Cell.Utf8("u"),
        Cell.Int64(1L),
      ),
      Vector(
        Cell.Int32(1),
        Cell.Int32(0),
        Cell.Int32(1),
        Cell.Utf8(""),
        Cell.Utf8("u"),
        Cell.Int64(1L),
      ),
    )
  }

  "a host alias" should "group the published replace" in {
    val sql =
      s"""select regexp_replace(Referer, '${HostText.pattern}', '${HostText.replacement}') as k,
         |avg(length(Referer)) as l, count(*) as c, min(Referer)
         |from hits where Referer <> ''
         |group by k
         |having count(*) > 1
         |order by l desc""".stripMargin
    same(sql, Map("hits" -> referers())) shouldBe List(
      Vector(
        Cell.Utf8("example.com"),
        Cell.Float64(25.0),
        Cell.Int64(2L),
        Cell.Utf8("https://www.example.com/a"),
      ),
      Vector(
        Cell.Utf8("other.com"),
        Cell.Float64(24.0),
        Cell.Int64(2L),
        Cell.Utf8("https://www.other.com/xx"),
      ),
    )
  }

  "a grouped length" should "average UTF-16 units and apply having" in {
    val sql =
      """select k, avg(length(s)) as l, count(*) as c from t
        |group by k having count(*) > 1 order by k""".stripMargin
    same(sql, Map("t" -> lengths())) shouldBe List(
      Vector(Cell.Int32(1), Cell.Float64(1.0), Cell.Int64(4L)),
      Vector(Cell.Int32(2), Cell.Float64(2.0), Cell.Int64(2L)),
    )
  }

  "a host alias" should "keep a referer the pattern does not match" in {
    val sql =
      s"""select regexp_replace(Referer, '${HostText.pattern}', '${HostText.replacement}') as k,
         |count(*) as c from t
         |group by k having count(*) > 1 order by c desc""".stripMargin
    same(sql, Map("t" -> unmatched())) shouldBe List(
      Vector(Cell.Utf8("example.com"), Cell.Int64(3L)),
      Vector(Cell.Utf8("not-a-url"), Cell.Int64(2L)),
    )
  }

  "length" should "group when the key is selected" in {
    val sql =
      "select length(SearchPhrase) as n, count(*) as c from hits group by n order by n"
    same(sql, Map("hits" -> phrases())) shouldBe List(
      Vector(Cell.Int32(1), Cell.Int64(2L)),
      Vector(Cell.Int32(3), Cell.Int64(1L)),
    )
  }

  /** Both paths. The statement's order is the assertion. */
  private def same(
      sql: String,
      tables: Map[String, Dataset[Row]],
  ): List[Vector[Cell]] =
    val columnar = run(sql, tables, columnar = true)
    val plain = run(sql, tables, columnar = false)
    columnar shouldBe plain
    columnar

  private def run(
      sql: String,
      tables: Map[String, Dataset[Row]],
      columnar: Boolean,
  ): List[Vector[Cell]] =
    EngineConfig.set(base.copy(columnarExecution = columnar))
    Sql.run(sql, tables) match
      case QueryResult.Rows(result) =>
        val shape = PhysicalPlanner.lower(result.plan).map(_.shape).getOrElse("none")
        if columnar then shape should not be "none"
        result.collect().toList.map(_.cells)
      case QueryResult.Value(Some(_), _) => fail(s"expected rows: $sql")

      case QueryResult.Value(None, _) => fail("expected a scalar value")

  /** Flag 1 twice at 5, flag 0 once at 9, and a null flag that the case drops. */
  private def flags(): Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("flag", Array(1, 1, 0, 0), Array(true, true, true, false)),
        WideInput.ints("n", Array(5, 5, 9, 4)),
      ),
      1,
    )

  /**
   * Two organic rows share the referer. One paid row takes the empty arm. A null search engine
   * makes the case null, and that key is dropped.
   */
  private def sources(): Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("TraficSourceID", Array(1, 1, 1, 1)),
        WideInput
          .nullableInts("SearchEngineID", Array(0, 0, 0, 0), Array(true, true, true, false)),
        WideInput.ints("AdvEngineID", Array(0, 0, 1, 0)),
        WideInput.strings("Referer", Array("ref", "ref", "other", "kept")),
        WideInput.strings("URL", Array("u", "u", "u", "u")),
      ),
      1,
    )

  /**
   * Two hosts have two rows each. Lengths are 25 and 24. One bare referer and one null stay out of
   * the having.
   */
  private def referers(): Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableStrings(
          "Referer",
          Array(
            "https://www.example.com/a",
            "https://www.example.com/b",
            "https://www.other.com/xx",
            "https://www.other.com/yy",
            "plain",
            "",
          ),
          Array(true, true, true, true, true, false),
        ),
      ),
      1,
    )

  /**
   * `"é"` is one UTF-16 unit and `"e"` plus a combining accent is two. One group is a single row,
   * so having drops it.
   */
  private def lengths(): Dataset[Row] =
    val acute = "\u00e9"
    val composed = "e\u0301"
    DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array(1, 1, 1, 1, 2, 2, 3)),
        WideInput.strings("s", Array(acute, acute, acute, acute, composed, composed, acute)),
      ),
      1,
    )

  /** A bare string, a host with no slash, and a line break after the slash stay unchanged. */
  private def unmatched(): Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableStrings(
          "Referer",
          Array(
            "https://www.example.com/a",
            "https://www.example.com/b",
            "http://example.com/z",
            "not-a-url",
            "not-a-url",
            "https://no-slash",
            "https://example.com/\nrest",
            "",
          ),
          Array(true, true, true, true, true, true, true, false),
        ),
      ),
      1,
    )

  private def phrases(): Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(WideInput.strings("SearchPhrase", Array("a", "b", "cat"))),
      1,
    )

package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}
import com.ewoodbury.scarlet.support.Check

/** `LIKE` inside AND, OR, and NOT. A lone `LIKE` stays a column filter. */
class TestSqlLikeOr extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val original = ScarletConf.get
  private val base = original.copy(
    columnarExecution = true,
    columnarBatchSize = 4,
    threadPoolSize = 2,
    defaultShufflePartitions = 2,
    spillEnabled = false,
  )

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    ScarletConf.set(base)

  override def afterEach(): Unit =
    ScarletConf.set(original)
    ()

  "or of like" should "keep both titles and drop a third" in {
    val sql = "select title from books where title like 'a%' or title like 'b%' order by title"
    titles(sql) shouldBe List(
      Vector(Cell.Utf8("alpha")),
      Vector(Cell.Utf8("alpine")),
      Vector(Cell.Utf8("beta")),
    )
    val counted = count("select count(*) from books where title like 'a%' or title like 'b%'")
    counted.result shouldBe 3L
    counted.shape shouldBe filterShape(5, 5)
    val exprs = booleanExprs(counted.plan)
    ops(exprs) shouldBe List(CompareOp.Like, CompareOp.Like)
    hasOr(exprs) shouldBe true
    hasNot(exprs) shouldBe false
  }

  "not like" should "stay the unlike compare" in {
    val sql =
      "select title from books where title not like 'a%' or title like 'b%' order by title"
    titles(sql) shouldBe List(Vector(Cell.Utf8("beta")), Vector(Cell.Utf8("other")))
    val counted =
      count("select count(*) from books where title not like 'a%' or title like 'b%'")
    counted.result shouldBe 2L
    counted.shape shouldBe filterShape(5, 5)
    val exprs = booleanExprs(counted.plan)
    ops(exprs) shouldBe List(CompareOp.Like, CompareOp.Unlike)
    hasNot(exprs) shouldBe false
  }

  "and of like" should "require both patterns on that side" in {
    val sql =
      """select title from books
        |where (title like 'a%' and title like '%a') or title like 'o%'
        |order by title""".stripMargin
    titles(sql) shouldBe List(Vector(Cell.Utf8("alpha")), Vector(Cell.Utf8("other")))
    val counted = count(
      "select count(*) from books where (title like 'a%' and title like '%a') or title like 'o%'",
    )
    counted.result shouldBe 2L
    counted.shape shouldBe filterShape(8, 8)
    val exprs = booleanExprs(counted.plan)
    ops(exprs) shouldBe List(CompareOp.Like, CompareOp.Like, CompareOp.Like)
    hasAnd(exprs) shouldBe true
    hasOr(exprs) shouldBe true
  }

  "not of or" should "keep the title that matches neither pattern" in {
    val sql =
      "select title from books where not (title like 'a%' or title like 'b%') order by title"
    titles(sql) shouldBe List(Vector(Cell.Utf8("other")))
    val counted =
      count("select count(*) from books where not (title like 'a%' or title like 'b%')")
    counted.result shouldBe 1L
    counted.shape shouldBe filterShape(6, 6)
    val exprs = booleanExprs(counted.plan)
    ops(exprs) shouldBe List(CompareOp.Like, CompareOp.Like)
    hasOr(exprs) shouldBe true
    hasNot(exprs) shouldBe true
  }

  "not of and" should "drop only the title that matches both patterns" in {
    val sql =
      "select title from books where not (title like 'a%' and title like '%a') order by title"
    titles(sql) shouldBe List(
      Vector(Cell.Utf8("alpine")),
      Vector(Cell.Utf8("beta")),
      Vector(Cell.Utf8("other")),
    )
    val counted =
      count("select count(*) from books where not (title like 'a%' and title like '%a')")
    counted.result shouldBe 3L
    counted.shape shouldBe filterShape(6, 6)
    val exprs = booleanExprs(counted.plan)
    ops(exprs) shouldBe List(CompareOp.Like, CompareOp.Like)
    hasAnd(exprs) shouldBe true
    hasOr(exprs) shouldBe false
    hasNot(exprs) shouldBe true
  }

  "a lone like" should "stay a column filter" in {
    val counted = count("select count(*) from books where title like 'a%'")
    counted.result shouldBe 2L
    counted.shape shouldBe "WideFilter0(Scan)"
    columnFilter(counted.plan, CompareOp.Like, "a%")
    val unlike = count("select count(*) from books where title not like 'a%'")
    unlike.result shouldBe 2L
    unlike.shape shouldBe "WideFilter0(Scan)"
    columnFilter(unlike.plan, CompareOp.Unlike, "a%")
  }

  "and of comparisons" should "keep the row that matches both" in {
    val counted =
      count("select count(*) from books where title = 'alpha' and title <> 'beta'")
    counted.result shouldBe 1L
    counted.shape shouldBe "WideFilter0(WideFilter0(Scan))"
  }

  "and of two likes" should "stay two column filters" in {
    val counted =
      count("select count(*) from books where title like 'a%' and title like '%a'")
    counted.result shouldBe 1L
    counted.shape shouldBe "WideFilter0(WideFilter0(Scan))"
  }

  "a refused like" should "name the node" in {
    refused("select count(*) from books where title like 'a%' escape '!'", "LikeExpression")
    refused("select count(*) from books where title like binary 'a%'", "LikeExpression")
    refused(
      "select count(*) from books where title like 'a%' or title like 'b%' escape '!'",
      "LikeExpression",
    )
    refused(
      "select count(*) from books where title like 'a%' or title like binary 'b%'",
      "LikeExpression",
    )
    refused("select count(*) from books where title ilike 'a%' escape '!'", "LikeExpression")
  }

  "a pattern on the left" should "stay unordered" in {
    refused("select count(*) from books where 'a%' like title", "a pattern is not ordered")
  }

  private final case class Counted(result: Long, shape: String, plan: Plan[WideRow])

  private def titles(sql: String): List[Vector[Cell]] =
    val columnar = listed(sql, columnar = true)
    val rows = listed(sql, columnar = false)
    columnar shouldBe rows
    columnar

  private def listed(sql: String, columnar: Boolean): List[Vector[Cell]] =
    ScarletConf.set(base.copy(columnarExecution = columnar))
    Sql.run(sql, tables) match
      case SqlResult.Rows(rows) =>
        val shape = ColumnarPlanner.lower(rows.plan).map(_.shape).getOrElse("none")
        if columnar then shape should not be "none"
        rows.collect().toList.map(_.cells)
      case SqlResult.Value(_, _) => fail(s"expected rows: $sql")

  private def count(sql: String): Counted =
    val columnar = once(sql, columnar = true)
    val rows = once(sql, columnar = false)
    columnar.result shouldBe rows.result
    columnar

  private def once(sql: String, columnar: Boolean): Counted =
    ScarletConf.set(base.copy(columnarExecution = columnar))
    Sql.run(sql, tables) match
      case SqlResult.Value(result, plan) =>
        val shape = ColumnarPlanner.lower(plan).map(_.shape).getOrElse("none")
        if columnar then shape should not be "none"
        Counted(result, shape, plan)
      case SqlResult.Rows(_) => fail(s"expected a value: $sql")

  private def refused(sql: String, node: String): Unit =
    val thrown = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run(sql, tables)
    }
    thrown.getMessage should include(node)

  private def tables: Map[String, DistCollection[WideRow]] =
    Map("books" -> books())

  private def books(): DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(WideInput.strings("title", Array("alpha", "alpine", "beta", "other"))),
      2,
    )

  private def columnFilter(plan: Plan[WideRow], op: CompareOp, pattern: String): Unit =
    bound(plan) match
      case Rel.Filter(input, 0, ColumnCompare(found, ColumnLiteral.Utf8(text))) =>
        Check.same(found, op) shouldBe true
        Check.same(text, pattern) shouldBe true
        computes(input) shouldBe List.empty[ColumnExpr]
      case other => fail(s"expected a column filter, found $other")

  private def booleanExprs(plan: Plan[WideRow]): List[ColumnExpr] = bound(plan) match
    case Rel.Filter(input, _, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true))) =>
      computes(input)
    case other => fail(s"expected a boolean filter, found $other")

  private def bound(plan: Plan[WideRow]): Rel = plan match
    case Plan.RelOp(rel, _) => rel
    case other =>
      RelOf.fromWide(other).getOrElse(fail(s"expected Rel, found $other"))

  private def computes(rel: Rel): List[ColumnExpr] = rel match
    case Rel.Compute(input, expr, _) => expr :: computes(input)
    case _ => Nil

  private def ops(exprs: List[ColumnExpr]): List[CompareOp] =
    exprs.collect { case ColumnExpr.Compare(op, _, _) => op }

  private def hasAnd(exprs: List[ColumnExpr]): Boolean =
    exprs.exists {
      case ColumnExpr.And(_, _) => true
      case _ => false
    }

  private def hasOr(exprs: List[ColumnExpr]): Boolean =
    exprs.exists {
      case ColumnExpr.Or(_, _) => true
      case _ => false
    }

  private def hasNot(exprs: List[ColumnExpr]): Boolean =
    exprs.exists {
      case ColumnExpr.Not(_) => true
      case _ => false
    }

  private def filterShape(ordinal: Int, layers: Int): String =
    val computes = List.fill(layers)("WideCompute").foldLeft("Scan") { (inner, name) =>
      s"$name($inner)"
    }
    s"WideFilter$ordinal($computes)"

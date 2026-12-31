package com.ewoodbury.scarlet.core

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.columnar.internal.BatchFold
import com.ewoodbury.scarlet.core.internal.*
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.sql.{QueryResult, Sql, SqlParam}

/**
 * Constant folding and predicate pushdown. Each rule keeps the unoptimized rows, including nulls.
 * A side that can raise stays in the tree. Alias and join filters move only when that is exact.
 */
class TestFoldPushdown extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val original = EngineConfig.get
  private val base = original.copy(
    columnarExecution = true,
    columnarBatchSize = 4,
    threadPoolSize = 2,
    defaultPartitions = 2,
    spillEnabled = false,
    optimize = true,
  )
  private val scan = Rel.Scan(
    Schema(Vector(ColumnField("n", ColumnKind.Int32), ColumnField("m", ColumnKind.Int32))),
  )
  private val floatScan = Rel.Scan(Schema(Vector(ColumnField("f", ColumnKind.Float64))))
  private val ints = Vector(
    ColumnField("n", ColumnKind.Int32),
    ColumnField("m", ColumnKind.Int32),
  )

  override def beforeEach(): Unit =
    super.beforeEach()
    BatchFold.bind()
    ExecutionModuleSupport.initialize()
    EngineConfig.set(base)

  override def afterEach(): Unit =
    EngineConfig.set(original)
    ()

  "constant arithmetic" should "fold when the kernel result is the same value" in {
    folded(add(lit(1), lit(2))) shouldBe lit(3)
    // `Int.MaxValue + 1` overflows and raises at execution, so it stays unfolded.
    folded(add(lit(Int.MaxValue), lit(1))) shouldBe add(lit(Int.MaxValue), lit(1))
  }

  "a constant compare" should "fold to a bool" in {
    val expr = Expr.Call(
      ColumnExpr.Compare(CompareOp.Lt, 0, 1),
      Vector(lit(2), lit(3)),
    )
    folded(expr) shouldBe bool(true)
  }

  "boolean absorption" should "drop a quiet side and keep a side that can raise" in {
    folded(and(bool(true), Expr.Col(0))) shouldBe Expr.Col(0)
    folded(or(bool(false), Expr.Col(0))) shouldBe Expr.Col(0)
    folded(and(bool(false), Expr.Col(0))) shouldBe bool(false)
    folded(or(bool(true), Expr.Col(0))) shouldBe bool(true)
    folded(and(unknown, bool(false))) shouldBe bool(false)
    folded(or(unknown, bool(true))) shouldBe bool(true)
    hasDiv(folded(or(bool(true), divideByZero))) shouldBe true
    hasDiv(folded(and(bool(false), divideByZero))) shouldBe true
  }

  "not" should "flip a compare and drop a double negation" in {
    val flips = Vector(
      CompareOp.Eq -> CompareOp.Ne,
      CompareOp.Ne -> CompareOp.Eq,
      CompareOp.Lt -> CompareOp.Ge,
      CompareOp.Le -> CompareOp.Gt,
      CompareOp.Gt -> CompareOp.Le,
      CompareOp.Ge -> CompareOp.Lt,
    )
    flips.foreach { case (op, flipped) =>
      val compare = Expr.Call(
        ColumnExpr.Compare(op, 0, 1),
        Vector(Expr.Col(0), lit(1)),
      )
      val actual = folded(Expr.Call(ColumnExpr.Not(0), Vector(compare)))
      val expected = Expr.Call(
        ColumnExpr.Compare(flipped, 0, 1),
        Vector(Expr.Col(0), lit(1)),
      )
      actual shouldBe expected
    }
    val once = Expr.Call(ColumnExpr.Not(0), Vector(Expr.Col(0)))
    folded(Expr.Call(ColumnExpr.Not(0), Vector(once))) shouldBe Expr.Col(0)
  }

  "not" should "leave a float compare unflipped" in {
    val fields = Vector(ColumnField("f", ColumnKind.Float64))
    val compare = Expr.Call(
      ColumnExpr.Compare(CompareOp.Eq, 0, 1),
      Vector(Expr.Col(0), Expr.lit(ColumnLiteral.Float64(1.0))),
    )
    val expr = Expr.Call(ColumnExpr.Not(0), Vector(compare))
    ExprFold(expr, fields) shouldBe expr
    val project = Rel.Project(floatScan, Vector(Expr.Col(0) -> "f", expr -> "flag"))
    val filtered = Rel.Filter(
      project,
      1,
      ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)),
    )
    scanCompare(Optimize.simplify(filtered), CompareOp.Ne) shouldBe false
    val notEqual = Expr.Call(
      ColumnExpr.Compare(CompareOp.Ne, 0, 1),
      Vector(Expr.Col(0), Expr.lit(ColumnLiteral.Float64(1.0))),
    )
    val below = Expr.Call(
      ColumnExpr.Compare(CompareOp.Lt, 0, 1),
      Vector(Expr.Col(0), Expr.lit(ColumnLiteral.Float64(1.0))),
    )
    val above = Expr.Call(
      ColumnExpr.Compare(CompareOp.Gt, 0, 1),
      Vector(Expr.Col(0), Expr.lit(ColumnLiteral.Float64(1.0))),
    )
    val either = Expr.Call(ColumnExpr.Or(0, 1), Vector(below, above))
    ExprFold(Expr.Call(ColumnExpr.Not(0), Vector(notEqual)), fields) shouldBe
      Expr.Call(ColumnExpr.Not(0), Vector(either))
  }

  "a NaN compare" should "keep the same rows with optimize on and off" in {
    val queries = Vector(
      "select count(*) from t where not (f = 1.0)",
      "select count(*) from t where not (f <> 1.0)",
      "select count(*) from t where not (f > 1.0)",
      "select count(*) from t where not (f <= 1.0)",
      "select count(*) from t where f not in (1.0)",
    )
    Vector(doubles, floats).foreach { table =>
      val tables = Map("t" -> table)
      queries.foreach { sql =>
        val off = longValue(run(sql, tables, optimize = false))
        val on = longValue(run(sql, tables, optimize = true))
        withClue(sql) {
          on shouldBe off
          on shouldBe 2L
        }
      }
    }
  }

  "an identity cast" should "drop only when precision and scale stay" in {
    val decimal = Vector(ColumnField("d", ColumnKind.Decimal(10, 2)))
    val same = cast(ColumnKind.Decimal(10, 2))
    ExprFold(same, decimal) shouldBe Expr.Col(0)
    ExprFold(cast(ColumnKind.Decimal(12, 2)), decimal) shouldBe cast(ColumnKind.Decimal(12, 2))
    ExprFold(cast(ColumnKind.Decimal(10, 4)), decimal) shouldBe cast(ColumnKind.Decimal(10, 4))
    val widened = Expr.Call(ColumnExpr.Cast(0, ColumnKind.Int64), Vector(Expr.Col(0)))
    ExprFold(widened, ints) shouldBe widened
  }

  "a one-element membership" should "become a scalar compare" in {
    val one = ColumnCompare(CompareOp.Eq, ColumnLiteral.Int32s(Vector(4)))
    Optimize.simplify(Rel.Filter(scan, 0, one)) shouldBe Rel.Filter(
      scan,
      0,
      ColumnCompare(CompareOp.Eq, ColumnLiteral.Int32(4)),
    )
    val many = ColumnCompare(CompareOp.Eq, ColumnLiteral.Int32s(Vector(4, 5)))
    Optimize.simplify(Rel.Filter(scan, 0, many)) shouldBe Rel.Filter(scan, 0, many)
    val price = ColumnCompare(
      CompareOp.Eq,
      ColumnLiteral.Decimals(10, 2, Vector(150L, 50L)),
    )
    ExprFold.tighten(price) shouldBe price
    ExprFold.tighten(
      ColumnCompare(CompareOp.Eq, ColumnLiteral.Decimals(10, 2, Vector(150L))),
    ) shouldBe ColumnCompare(CompareOp.Eq, ColumnLiteral.Decimal(10, 2, 150L))
  }

  "a folded compare" should "filter the source column" in {
    val compare = Expr.Call(
      ColumnExpr.Compare(CompareOp.Gt, 0, 1),
      Vector(Expr.Col(0), lit(0)),
    )
    val project = Rel.Project(
      scan,
      Vector(Expr.Col(0) -> "n", Expr.Col(1) -> "m", compare -> "flag"),
    )
    val filtered = Rel.Filter(
      project,
      2,
      ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)),
    )
    scanCompare(Optimize.simplify(filtered), CompareOp.Gt) shouldBe true
  }

  "folded sql" should "match the unoptimized rows" in {
    val tables = Map("t" -> numbers)
    agree("select 1 + 2 as s from t order by n", tables)
    agree("select n from t where 2 < 3 order by n", tables)
    agree("select n from t where 2 > 3 order by n", tables)
    agree("select n from t where 1 = 0 or n > 0 order by n", tables)
    agree("select n from t where 1 = 1 and n > 0 order by n", tables)
    agree("select n from t where not not (n > 0) order by n", tables)
    agree("select n from t where not (n = 1) order by n", tables)
    agree("select n from t where n in (1) order by n", tables)
    agree("select n from t where n not in (1) order by n", tables)
    agree("select n from t where cast(n as integer) > 0 order by n", tables)
    agree("select cast(n as bigint) as w from t order by n", tables)
    agreeThrow("select n from t where 1 = 1 or n // 0 = 1 order by n", tables)
  }

  "null operands" should "keep three-valued results" in {
    val tables = Map("t" -> numbers)
    agree("select id from t where (1 = 0 and n > 0) or 1 = 0 order by id", tables)
    agree("select id from t where 1 = 1 or n > 0 order by id", tables)
    agree("select id from t where 1 = 0 or n > 0 order by id", tables)
    agree("select id from t where not (n = 1) order by id", tables)
  }

  "an alias and a derived table" should "filter the underlying column" in {
    val tables = Map("t" -> numbers)
    val renamed = "select b from (select m, n as b from t) s where b > 0 order by b"
    val derived = "select b from (select n from t) s(b) where b > 0 order by b"
    agree(renamed, tables)
    agree(derived, tables)
    scanCompare(plan(renamed, tables), CompareOp.Gt) shouldBe true
    scanCompare(plan(derived, tables), CompareOp.Gt) shouldBe true
  }

  "an inner join" should "push a single-side filter to either input" in {
    val tables = Map("l" -> lefts, "r" -> rights)
    val leftSql = "select l.id from l join r on l.n = r.n where l.id = 1 order by l.id"
    val rightSql = "select l.id from l join r on l.n = r.n where r.m = 20 order by l.id"
    agree(leftSql, tables)
    agree(rightSql, tables)
    joinSide(plan(leftSql, tables), left = true) shouldBe true
    joinSide(plan(rightSql, tables), left = false) shouldBe true
  }

  "a left join" should "keep a right-side filter above the join" in {
    val tables = Map("l" -> lefts, "r" -> rights)
    val rightSql =
      "select l.id, r.m from l left join r on l.n = r.n where r.m > 0 order by l.id"
    val leftSql =
      "select l.id, r.m from l left join r on l.n = r.n where l.n > 0 order by l.id"
    val nullSql =
      "select l.id from l left join r on l.n = r.n where l.n is null order by l.id"
    agree(rightSql, tables)
    agree(leftSql, tables)
    agree(nullSql, tables)
    aboveOuter(plan(rightSql, tables)) shouldBe true
    underLeft(plan(leftSql, tables)) shouldBe true
  }

  "a prepared filter" should "return the same rows twice" in {
    val tables = Map("t" -> numbers)
    val prepared = Sql.prepare("select n from t where 1 = 0 or n > ? order by n")
    val params = Vector(SqlParam.Int(0L))
    val first = cells(prepared.run(tables, params, QueryOptions.default))
    val second = cells(prepared.run(tables, params, QueryOptions.default))
    first shouldBe second
    first shouldBe cells(Sql.run("select n from t where n > 0 order by n", tables))
  }

  private def folded(expr: Expr): Expr = ExprFold(expr, ints)

  private def lit(value: Int): Expr = Expr.lit(ColumnLiteral.Int32(value))

  private def bool(value: Boolean): Expr = Expr.lit(ColumnLiteral.Bool(value))

  private def add(left: Expr, right: Expr): Expr =
    Expr.Call(ColumnExpr.Add(0, 1), Vector(left, right))

  private def and(left: Expr, right: Expr): Expr =
    Expr.Call(ColumnExpr.And(0, 1), Vector(left, right))

  private def or(left: Expr, right: Expr): Expr =
    Expr.Call(ColumnExpr.Or(0, 1), Vector(left, right))

  private def cast(to: ColumnKind): Expr =
    Expr.Call(ColumnExpr.Cast(0, to), Vector(Expr.Col(0)))

  /** A searched case whose condition is false, so the value is null. */
  private def unknown: Expr =
    val flag = Expr.Call(ColumnExpr.IsTrue(0), Vector(bool(false)))
    Expr.Call(ColumnExpr.Case(0, Some(1), None), Vector(flag, bool(true)))

  private def divideByZero: Expr =
    Expr.Call(ColumnExpr.Div(0, 1), Vector(lit(1), lit(0)))

  private def hasDiv(expr: Expr): Boolean = expr match
    case Expr.Call(_: ColumnExpr.Div, _) => true
    case Expr.Call(_, args) => args.exists(hasDiv)
    case Expr.Col(_) => false
    case _: Expr.Opaque => false

  private def agree(sql: String, tables: Map[String, Dataset[Row]]): Unit =
    cells(run(sql, tables, optimize = false)) shouldBe cells(run(sql, tables, optimize = true))

  private def agreeThrow(sql: String, tables: Map[String, Dataset[Row]]): Unit =
    val off = intercept[Exception] {
      val _ = cells(run(sql, tables, optimize = false))
    }
    val on = intercept[Exception] {
      val _ = cells(run(sql, tables, optimize = true))
    }
    on.getMessage shouldBe off.getMessage

  private def plan(sql: String, tables: Map[String, Dataset[Row]]): Rel =
    run(sql, tables, optimize = true) match
      case QueryResult.Rows(rows) =>
        RelOf.fromWide(rows.plan).getOrElse(fail("plan is not wide"))
      case QueryResult.Value(Some(_), _) => fail("expected rows")

      case QueryResult.Value(None, _) => fail("expected a scalar value")
  private def run(
      sql: String,
      tables: Map[String, Dataset[Row]],
      optimize: Boolean,
  ): QueryResult =
    EngineConfig.set(base.copy(optimize = optimize))
    Sql.run(sql, tables)

  private def longValue(result: QueryResult): Long = result match
    case QueryResult.Value(Some(found), _) => found
    case QueryResult.Value(None, _) => fail("expected a value")
    case QueryResult.Rows(_) => fail("expected a value")

  private def cells(result: QueryResult): Vector[Vector[Cell]] = result match
    case QueryResult.Rows(rows) => rows.collect().map(_.cells).toVector
    case QueryResult.Value(Some(_), _) => fail("expected rows")

    case QueryResult.Value(None, _) => fail("expected a scalar value")
  private def scanCompare(rel: Rel, op: CompareOp): Boolean = rel match
    case Rel.Filter(Rel.Scan(_, _), _, ColumnCompare(found, _)) => found == op
    case Rel.Filter(input, _, _) => scanCompare(input, op)
    case Rel.Project(input, _, _) => scanCompare(input, op)
    case Rel.Sort(input, _, _) => scanCompare(input, op)
    case Rel.Limit(input, _, _) => scanCompare(input, op)
    case Rel.Join(left, right, _, _, _, _, _, _) =>
      scanCompare(left, op) || scanCompare(right, op)
    case Rel.Aggregate(input, _, _, _) => scanCompare(input, op)
    case Rel.Distinct(input) => scanCompare(input, op)
    case Rel.Union(left, right) => scanCompare(left, op) || scanCompare(right, op)
    case Rel.Intersect(left, right, _) => scanCompare(left, op) || scanCompare(right, op)
    case Rel.Except(left, right, _) => scanCompare(left, op) || scanCompare(right, op)
    case Rel.Window(input, _, _, _, _) => scanCompare(input, op)
    case Rel.Unnest(input, _, _, _) => scanCompare(input, op)
    case Rel.FilterOpaque(input, _, _) => scanCompare(input, op)
    case Rel.Scan(_, _) | Rel.ElemScan(_) => false

  private def joinSide(rel: Rel, left: Boolean): Boolean = rel match
    case Rel.Join(lhs, rhs, _, _, _, false, _, _) =>
      scanCompare(if left then lhs else rhs, CompareOp.Eq)
    case Rel.Project(input, _, _) => joinSide(input, left)
    case Rel.Filter(input, _, _) => joinSide(input, left)
    case Rel.Sort(input, _, _) => joinSide(input, left)
    case _ => false

  private def aboveOuter(rel: Rel): Boolean = rel match
    case Rel.Filter(join: Rel.Join, column, _) if join.outer =>
      WideFields.knownRel(join.left).exists(_.length <= column)
    case Rel.Project(input, _, _) => aboveOuter(input)
    case Rel.Sort(input, _, _) => aboveOuter(input)
    case Rel.Filter(input, _, _) => aboveOuter(input)
    case _ => false

  private def underLeft(rel: Rel): Boolean = rel match
    case Rel.Join(left, _, _, _, _, true, _, _) => scanCompare(left, CompareOp.Gt)
    case Rel.Project(input, _, _) => underLeft(input)
    case Rel.Filter(input, _, _) => underLeft(input)
    case Rel.Sort(input, _, _) => underLeft(input)
    case _ => false

  private def doubles: Dataset[Row] =
    DatasetPlans.ofColumns(Vector(WideInput.doubles("f", Array(Double.NaN, 1.0, 2.0))), 2)

  private def floats: Dataset[Row] =
    DatasetPlans.ofColumns(Vector(WideInput.floats("f", Array(Float.NaN, 1.0f, 2.0f))), 2)

  private def numbers: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3, 4)),
        WideInput.nullableInts("n", Array(1, 0, -1, 0), Array(true, true, true, false)),
        WideInput.ints("m", Array(10, 20, 30, 40)),
      ),
      2,
    )

  private def lefts: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3, 4)),
        WideInput.nullableInts("n", Array(1, 2, 0, 4), Array(true, true, false, true)),
      ),
      2,
    )

  private def rights: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("n", Array(1, 0, 9), Array(true, false, true)),
        WideInput.nullableInts("m", Array(20, 30, 40), Array(true, true, false)),
      ),
      2,
    )

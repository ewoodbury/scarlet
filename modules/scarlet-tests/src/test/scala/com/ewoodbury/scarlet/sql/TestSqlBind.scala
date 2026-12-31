package com.ewoodbury.scarlet.sql

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport

/**
 * Optimize on and off agree on rows and partition counts. SQL always rebuilds from Rel. A scalar
 * long is computed on the same plan that is attached. Optimize on simplifies that plan first.
 */
class TestSqlBind extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val original = EngineConfig.get
  private val base = original.copy(
    columnarExecution = true,
    columnarBatchSize = 4,
    threadPoolSize = 2,
    defaultPartitions = 2,
    spillEnabled = false,
    optimize = true,
  )

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    EngineConfig.set(base)

  override def afterEach(): Unit =
    EngineConfig.set(original)
    ()

  "a filtered select" should "match optimize on and off" in {
    sameRowsAndPartitions("select n from t where n > 0", Map("t" -> numbers))
  }

  "a derived filter of a project" should "match on vs off and drop the unread inner column" in {
    val sql = "select n from (select m, n from t) s where n > 0"
    val (off, on) = both(sql, Map("t" -> numbers))
    on.cells shouldBe off.cells
    on.parts shouldBe off.parts
    val bound = RelOf.fromWide(off.plan).getOrElse(fail("off plan did not read as Rel"))
    val simplified = Optimize.simplify(bound)
    RelOf.fromWide(on.plan) shouldBe Some(simplified)
    hasUnreadInnerPair(simplified) shouldBe false
  }

  "a derived filter of a compute" should "match on vs off and filter under the compute" in {
    val sql = "select n, s from (select n, n + m as s from t) q where n > 0"
    val (off, on) = both(sql, Map("t" -> numbers))
    on.cells shouldBe off.cells
    on.parts shouldBe off.parts
    val bound = RelOf.fromWide(off.plan).getOrElse(fail("off plan did not read as Rel"))
    val simplified = Optimize.simplify(bound)
    RelOf.fromWide(on.plan) shouldBe Some(simplified)
    filterOverCompute(simplified) shouldBe false
  }

  "an inner join" should "match on vs off" in {
    sameRowsAndPartitions(
      "select l.n, r.m from l join r on l.n = r.n order by l.n",
      Map("l" -> numbers, "r" -> rights),
    )
  }

  "a group" should "match on vs off" in {
    sameRowsAndPartitions(
      "select k, count(*) as c from g group by k order by k",
      Map("g" -> grouped),
    )
  }

  "a left join" should "match on vs off" in {
    sameRowsAndPartitions(
      "select l.n, r.m from l left join r on l.n = r.n order by l.n",
      Map("l" -> numbers, "r" -> rights),
    )
  }

  "a three-valued where" should "match on vs off" in {
    sameRowsAndPartitions(
      "select id from t where flag = 1 or v = 1 order by id",
      Map("t" -> logic),
    )
  }

  "a decimal filter" should "match on vs off" in {
    sameRowsAndPartitions(
      "select price from t where price > 1.00 order by price",
      Map("t" -> prices),
    )
  }

  "an empty scan" should "match on vs off" in {
    sameRowsAndPartitions("select n from t where n > 0", Map("t" -> emptyNumbers))
  }

  "an ungrouped count" should "match the attached plan" in {
    val tables = Map("t" -> numbers)
    val off = scalar("select count(*) from t", tables, optimize = false)
    val on = scalar("select count(*) from t", tables, optimize = true)
    on.value shouldBe off.value
    on.value shouldBe 3L
    DatasetPlans(on.plan).count() shouldBe on.value
    DatasetPlans(off.plan).count() shouldBe off.value
    val counted = scalar("select count(n) from t", tables, optimize = true)
    val countedOff = scalar("select count(n) from t", tables, optimize = false)
    counted.value shouldBe on.value
    countedOff.value shouldBe counted.value
    DatasetPlans(counted.plan).count() shouldBe counted.value
    DatasetPlans(countedOff.plan).count() shouldBe countedOff.value
  }

  private def sameRowsAndPartitions(
      sql: String,
      tables: Map[String, Dataset[Row]],
  ): Unit =
    val (off, on) = both(sql, tables)
    on.cells shouldBe off.cells
    on.parts shouldBe off.parts

  private def both(
      sql: String,
      tables: Map[String, Dataset[Row]],
  ): (Run, Run) =
    (
      run(sql, tables, optimize = false),
      run(sql, tables, optimize = true),
    )

  private def run(
      sql: String,
      tables: Map[String, Dataset[Row]],
      optimize: Boolean,
  ): Run =
    EngineConfig.set(base.copy(optimize = optimize))
    Sql.run(sql, tables) match
      case QueryResult.Rows(rows) =>
        val parts = ExecutionService.get.executePartitions(rows.plan)
        Run(
          rows.plan,
          parts.size,
          rows.collect().toList.map(_.cells),
        )
      case QueryResult.Value(Some(_), _) => fail(s"expected rows: $sql")

      case QueryResult.Value(None, _) => fail("expected a scalar value")
  private def scalar(
      sql: String,
      tables: Map[String, Dataset[Row]],
      optimize: Boolean,
  ): Scalar =
    EngineConfig.set(base.copy(optimize = optimize))
    Sql.run(sql, tables) match
      case QueryResult.Value(Some(value), rows) => Scalar(value, rows.plan)
      case QueryResult.Value(None, _) => fail(s"expected a value: $sql")
      case QueryResult.Rows(_) => fail(s"expected a value: $sql")

  /** True when a filter on a source column is still above a compute. */
  private def filterOverCompute(rel: Rel): Boolean = rel match
    case Rel.Filter(Rel.Project(_, spec, None), column, _)
        if spec.lift(column).exists(_._1.isInstanceOf[Expr.Col]) &&
          spec.exists(_._1.isInstanceOf[Expr.Call]) =>
      true
    case Rel.Project(input, _, None) => filterOverCompute(input)
    case Rel.Project(_, _, Some(_)) => false
    case Rel.Filter(input, _, _) => filterOverCompute(input)
    case Rel.Limit(input, _, _) => filterOverCompute(input)
    case Rel.Sort(input, _, _) => filterOverCompute(input)
    case Rel.Aggregate(input, _, _, _) => filterOverCompute(input)
    case Rel.Join(left, right, _, _, _, _, _, _) =>
      filterOverCompute(left) || filterOverCompute(right)
    case Rel.Union(left, right) => filterOverCompute(left) || filterOverCompute(right)
    case Rel.Distinct(input) => filterOverCompute(input)
    case Rel.Intersect(left, right, _) => filterOverCompute(left) || filterOverCompute(right)
    case Rel.Except(left, right, _) => filterOverCompute(left) || filterOverCompute(right)
    case Rel.Window(input, _, _, _, _) => filterOverCompute(input)
    case Rel.Unnest(input, _, _, _) => filterOverCompute(input)
    case Rel.FilterOpaque(input, _, _) => filterOverCompute(input)
    case Rel.Scan(_, _) => false
    case Rel.ElemScan(_) => false

  /** True when a nested project still carries an inner column the outer project does not read. */
  private def hasUnreadInnerPair(rel: Rel): Boolean = rel match
    case Rel.Project(Rel.Project(_, inner, None), outer, None) =>
      val read = outer.flatMap(o => Expr.columns(o._1)).toSet
      read.exists(ordinal => ordinal < 0 || ordinal >= inner.size) || read.size < inner.size
    case Rel.Project(input, _, None) => hasUnreadInnerPair(input)
    case Rel.Project(_, _, Some(_)) => false
    case Rel.Filter(input, _, _) => hasUnreadInnerPair(input)
    case Rel.Limit(input, _, _) => hasUnreadInnerPair(input)
    case Rel.Sort(input, _, _) => hasUnreadInnerPair(input)
    case Rel.Aggregate(input, _, _, _) => hasUnreadInnerPair(input)
    case Rel.Join(left, right, _, _, _, _, _, _) =>
      hasUnreadInnerPair(left) || hasUnreadInnerPair(right)
    case Rel.Union(left, right) => hasUnreadInnerPair(left) || hasUnreadInnerPair(right)
    case Rel.Distinct(input) => hasUnreadInnerPair(input)
    case Rel.Intersect(left, right, _) => hasUnreadInnerPair(left) || hasUnreadInnerPair(right)
    case Rel.Except(left, right, _) => hasUnreadInnerPair(left) || hasUnreadInnerPair(right)
    case Rel.Window(input, _, _, _, _) => hasUnreadInnerPair(input)
    case Rel.Unnest(input, _, _, _) => hasUnreadInnerPair(input)
    case Rel.FilterOpaque(input, _, _) => hasUnreadInnerPair(input)
    case Rel.Scan(_, _) => false
    case Rel.ElemScan(_) => false

  private def numbers: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(WideInput.ints("n", Array(1, 0, 2)), WideInput.ints("m", Array(10, 11, 12))),
      2,
    )

  private def emptyNumbers: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(WideInput.ints("n", Array.empty[Int]), WideInput.ints("m", Array.empty[Int])),
      2,
    )

  private def rights: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(WideInput.ints("n", Array(1, 3)), WideInput.ints("m", Array(20, 30))),
      2,
    )

  private def grouped: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(WideInput.ints("k", Array(1, 1, 2)), WideInput.ints("n", Array(1, 2, 3))),
      2,
    )

  private def logic: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3, 4, 5, 6)),
        WideInput.ints("flag", Array(1, 1, 0, 0, 0, 2)),
        WideInput.nullableInts(
          "v",
          Array(0, 0, 0, 1, 1, 0),
          Array(false, false, false, true, true, false),
        ),
      ),
      2,
    )

  private def prices: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(WideInput.decimals("price", 4, 2, Array(150L, 50L, 80L))),
      2,
    )

  private final case class Run(plan: Plan[Row], parts: Int, cells: List[Vector[Cell]])
  private final case class Scalar(value: Long, plan: Plan[Row])

package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}
import com.ewoodbury.scarlet.support.Check

/**
 * The wide path and the row path agree, including the kernels and a null that a filter keeps.
 *
 * The null is off row 0. Order-by results compare in order. The other results compare as a
 * multiset.
 */
class TestWideOracle extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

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

  "wide and row" should "agree on filter, aggregate, join, sort, and distinct" in {
    val tables = Map("t" -> pairs(), "u" -> rights())
    agree(
      "select k, v from t where v > 0",
      tables,
      ordered = false,
    )
    agree("select count(*) as n from t where v > 0", tables, ordered = true)
    agree("select sum(v) as total from t where v > 0", tables, ordered = true)
    agree("select k, count(*) as n, sum(v) as total from t group by k", tables, ordered = false)
    agree(
      "select t.k as k, u.v as v from t join u on t.k = u.k",
      tables,
      ordered = false,
    )
    agree("select count(*) as n from t join u on t.k = u.k", tables, ordered = true)
    agree("select k, v from t order by k", tables, ordered = true)
    agree("select distinct k from t", tables, ordered = false)
    agree("select k, v from t order by v desc, k", tables, ordered = true)
    agree(
      "select case when k = 1 then 'a' when k = 2 then 'b' else 'c' end as arm from t",
      tables,
      ordered = false,
    )
  }

  it should "store each scan's row count and build the smaller join side" in {
    val left = DistCollection.ofColumns(
      Vector(WideInput.ints("k", Array(1)), WideInput.ints("v", Array(10))),
      1,
    )
    val right = rights()
    val counted = Sql.run("select k from t", Map("t" -> pairs())) match
      case SqlResult.Rows(found) => found.plan
      case SqlResult.Value(_, _) => fail("expected rows")
    scanRows(counted) shouldBe Some(4L)
    val recorded = left.joinColumns(right, 0, 0).plan match
      case Plan.RelOp(rel, _) => joinScans(rel)
      case _ => None
    recorded shouldBe Some((Some(1L), Some(3L)))
    ColumnarPlanner.lower(left.joinColumns(right, 0, 0).plan).map(_.shape) shouldBe Some(
      "WideProject(WideBroadcastJoin(Scan,Scan))",
    )
  }

  private def scanRows(plan: Plan[WideRow]): Option[Long] = plan match
    case Plan.RelOp(rel, _) => firstScan(rel)
    case _ => None

  private def joinScans(rel: Rel): Option[(Option[Long], Option[Long])] = rel match
    case Rel.Join(Rel.Scan(_, leftRows), Rel.Scan(_, rightRows), _, _, _, _, _, _) =>
      Some((leftRows, rightRows))
    case Rel.Project(input, _, None) => joinScans(input)
    case _ => None

  private def firstScan(rel: Rel): Option[Long] = rel match
    case Rel.Scan(_, rows) => rows
    case Rel.Project(input, _, None) => firstScan(input)
    case Rel.Filter(input, _, _) => firstScan(input)
    case Rel.Sort(input, _, _) => firstScan(input)
    case Rel.Aggregate(input, _, _, _) => firstScan(input)
    case _ => None

  private def pairs(): DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.nullableInts("k", Array(1, 0, 2, 1), Array(true, false, true, true)),
        WideInput.ints("v", Array(10, 20, 0, 30)),
      ),
      2,
    )

  private def rights(): DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.ints("k", Array(1, 3, 1)),
        WideInput.ints("v", Array(7, 8, 9)),
      ),
      2,
    )

  private def agree(
      sql: String,
      tables: Map[String, DistCollection[WideRow]],
      ordered: Boolean,
  ): Unit =
    val saved = ScarletConf.get
    try
      val columnar = run(sql, tables, columnar = true)
      val rows = run(sql, tables, columnar = false)
      if ordered then columnar shouldBe rows
      else columnar.sorted shouldBe rows.sorted
    finally ScarletConf.set(saved)

  private def run(
      sql: String,
      tables: Map[String, DistCollection[WideRow]],
      columnar: Boolean,
  ): Vector[String] =
    ScarletConf.set(base.copy(columnarExecution = columnar))
    Sql.run(sql, tables) match
      case SqlResult.Rows(found) => found.collect().map(Check.text).toVector
      case SqlResult.Value(result, _) => Vector(result.toString)

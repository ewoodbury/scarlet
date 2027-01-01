package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

final class TestLimitOffsetSpillShapes1529 extends AnyFlatSpec with Matchers with SqlBatch:

  private val n = 3000
  private val ks = Array.tabulate(n)(i => (n - i) % 997)
  private val vs = Array.tabulate(n)(i => (i * 37) % 1009)
  private val ds = Array.tabulate(n)(i => (i % 1000) * 1.25)
  private val ss = Array.tabulate(n)(i => "row" + (i % 500))
  private val t: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("k", ks),
      WideInput.ints("v", vs),
      WideInput.doubles("d", ds),
      WideInput.strings("s", ss),
    ),
    4,
  )
  private val u: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(WideInput.ints("k", Array.tabulate(997)(i => i)), WideInput.ints("label", Array.tabulate(997)(i => i * 10))),
    2,
  )
  private val tables: Map[String, Dataset[Row]] = Map("t" -> t, "u" -> u)

  private def run(sql: String): List[Vector[com.ewoodbury.scarlet.core.Cell]] =
    Sql.run(sql, tables) match
      case QueryResult.Rows(ds) => ds.collect().toList.map(_.cells)
      case other => fail(s"expected rows for $sql, found $other")

  private def cell(v: Int): com.ewoodbury.scarlet.core.Cell = com.ewoodbury.scarlet.core.Cell.Int32(v)

  "spill on, text key" should "keep limit and offset" in {
    EngineConfig.set(base.copy(spillEnabled = true, spillBudgetBytes = 1L, columnarBatchSize = 4))
    run("select s, k from t order by s asc, k asc, v asc limit 5 offset 3") shouldBe
      (0 until n).toList.sortBy(i => (ss(i), ks(i), vs(i))).slice(3, 8).map(i => Vector(com.ewoodbury.scarlet.core.Cell.Utf8(ss(i)), cell(ks(i))))
    run("select s, k from t order by s desc, k asc, v asc limit 5 offset 3") shouldBe
      (0 until n).toList.sortWith { (a, b) =>
        if ss(a) != ss(b) then ss(a) > ss(b) else if ks(a) != ks(b) then ks(a) < ks(b) else vs(a) < vs(b)
      }.slice(3, 8).map(i => Vector(com.ewoodbury.scarlet.core.Cell.Utf8(ss(i)), cell(ks(i))))
  }

  "spill on, double key" should "keep limit and offset" in {
    EngineConfig.set(base.copy(spillEnabled = true, spillBudgetBytes = 1L, columnarBatchSize = 4))
    run("select d, k from t order by d asc, k asc, v asc limit 5 offset 3") shouldBe
      (0 until n).toList.sortBy(i => (ds(i), ks(i), vs(i))).slice(3, 8).map(i => Vector(com.ewoodbury.scarlet.core.Cell.Float64(ds(i)), cell(ks(i))))
  }

  "spill on, group by" should "keep limit and offset" in {
    EngineConfig.set(base.copy(spillEnabled = true, spillBudgetBytes = 1L, columnarBatchSize = 4))
    val expected = (0 until n).toList.groupBy(i => ks(i)).map { case (k, idx) => (k, idx.length, idx.map(i => vs(i)).sum) }.toList
      .sortBy(x => (-x._3, x._1)).slice(2, 5).map { case (k, _, s) => Vector(cell(k), com.ewoodbury.scarlet.core.Cell.Int64(s.toLong)) }
    run("select k, sum(v) as s from t group by k order by s desc, k asc limit 3 offset 2") shouldBe expected
  }

  "spill on, join" should "keep limit and offset" in {
    EngineConfig.set(base.copy(spillEnabled = true, spillBudgetBytes = 1L, columnarBatchSize = 4))
    run("select t.k, t.v, u.label from t join u on t.k = u.k order by t.v asc, t.k asc, t.v asc limit 5 offset 3") shouldBe
      (0 until n).toList.sortBy(i => (vs(i), ks(i))).slice(3, 8).map(i => Vector(cell(ks(i)), cell(vs(i)), cell(ks(i) * 10)))
  }

  "spill on, distinct and union" should "keep limit and offset" in {
    EngineConfig.set(base.copy(spillEnabled = true, spillBudgetBytes = 1L, columnarBatchSize = 4))
    run("select distinct k from t order by k asc limit 5 offset 3") shouldBe
      ks.distinct.sorted.slice(3, 8).map(k => Vector(cell(k)))
    run("select k from t union all select k from u order by k asc limit 5 offset 3") shouldBe
      (ks.toList ++ (0 until 997).toList).sorted.slice(3, 8).map(k => Vector(cell(k)))
  }

end TestLimitOffsetSpillShapes1529

package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.columnar.internal.RankSplit
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * An ascending SQL sort on the first of two int columns, with every key present, runs the typed
 * sortByIntKey rank split. Ties keep input order across partitions, a null value stays null, and
 * the row path returns the same rows. A null key, a descending key, a key on the second column, or
 * a third column the select keeps stays on the wide radix. A select over a filtered sort keeps
 * only its columns and the keys through the sort.
 */
class TestSqlIntKeySort extends AnyFlatSpec with Matchers with SqlBatch:

  private val rows = 1000
  private val keys = Array.tabulate(rows)(row => (row * 7919) % 211 - 100)
  private val values = Array.tabulate(rows)(identity)
  private val valued = Array.tabulate(rows)(row => row % 13 != 0)
  private val keyed = Array.tabulate(rows)(row => row % 17 != 0)

  "an int-pair sort on the first column" should "keep ties in input order through the rank split" in {
    val source = table(3)(WideInput.ints("k", keys), WideInput.ints("v", values))
    val expected = values.indices
      .sortBy(keys(_))
      .map(row => Vector(Cell.Int32(keys(row)), Cell.Int32(values(row))))
      .toList
    routed("select k, v from t order by k", source) shouldBe true
    run("select k, v from t order by k", source) shouldBe expected
  }

  it should "keep a null value and sort rows a filter keeps" in {
    val source = table(3)(WideInput.ints("k", keys), WideInput.nullableInts("v", values, valued))
    routed("select k, v from t order by k", source) shouldBe true
    run("select k, v from t order by k", source).map(_.headOption).map {
      case Some(Cell.Int32(key)) => key
      case other => fail(s"unexpected key $other")
    } shouldBe keys.sorted.toList
    routed(
      "select k, v from t where k - k // 3 * 3 <> 0 and v >= 0 order by k",
      source,
    ) shouldBe true
    run("select v, k from t where v < 500 order by v", source).size shouldBe
      values.indices.count(row => valued(row) && values(row) < 500)
  }

  "a null key, a descending key, or a third column" should "keep the wide radix" in {
    val nulls = table(3)(WideInput.nullableInts("k", keys, keyed), WideInput.ints("v", values))
    routed("select k, v from t order by k", nulls) shouldBe false
    run("select k, v from t order by k", nulls).lastOption shouldBe
      values.indices.filterNot(keyed).lastOption.map(row => Vector(Cell.Null, Cell.Int32(row)))
    val dense = table(3)(WideInput.ints("k", keys), WideInput.ints("v", values))
    routed("select k, v from t order by k desc", dense) shouldBe false
    run("select k, v from t order by k desc", dense)
    routed("select k, v from t order by v", dense) shouldBe false
    run("select k, v from t order by v", dense)
    val wide =
      table(3)(WideInput.ints("k", keys), WideInput.ints("v", values), WideInput.ints("w", values))
    routed("select k, v, w from t order by k", wide) shouldBe false
    run("select k, v, w from t order by k", wide)
  }

  "a select of two int columns over a filtered sort" should "drop the third column before the sort" in {
    val wide =
      table(3)(WideInput.ints("k", keys), WideInput.ints("v", values), WideInput.ints("w", values))
    routed("select v, k from t where w >= 10 order by k", wide) shouldBe true
    run("select v, k from t where w >= 10 order by k", wide).size shouldBe rows - 10
    routed("select w from t where k - k // 3 * 3 <> 0 order by w desc", wide) shouldBe false
    run("select w from t where k - k // 3 * 3 <> 0 order by w desc", wide)
    run("select k from t where v >= 0 order by k, w", wide)
  }

  /** Whether the columnar sort ran the rank split. */
  private def routed(sql: String, source: Map[String, Dataset[Row]]): Boolean =
    RankSplit.resetForTest()
    val _ = cells(sql, source, columnar = true)
    RankSplit.mergePassesForTest > 0

  private def run(sql: String, source: Map[String, Dataset[Row]]): List[Vector[Cell]] =
    val columnar = cells(sql, source, columnar = true)
    columnar shouldBe cells(sql, source, columnar = false)
    columnar

  private def cells(
      sql: String,
      source: Map[String, Dataset[Row]],
      columnar: Boolean,
  ): List[Vector[Cell]] =
    EngineConfig.set(base.copy(columnarExecution = columnar))
    Sql.run(sql, source) match
      case QueryResult.Rows(result) =>
        if columnar then PhysicalPlanner.lower(result.plan).isDefined shouldBe true
        result.collect().toList.map(_.cells)
      case QueryResult.Value(Some(_), _) => fail(s"expected rows: $sql")
      case QueryResult.Value(None, _) => fail("expected a scalar value")

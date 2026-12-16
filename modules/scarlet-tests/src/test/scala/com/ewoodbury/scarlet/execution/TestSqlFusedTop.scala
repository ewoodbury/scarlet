package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.columnar.IntTopN
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/**
 * An int-pair SQL top-N (value descending, then key) right above the scan's filter folds the
 * survivors into the typed take heap. Each case checks the rows against the row path. A null key
 * or value, a third selected column, or another key order keeps the staged sort and limit.
 */
class TestSqlFusedTop extends AnyFlatSpec with Matchers with SqlBatch:

  private val rows = 50000
  private val keys = Array.tabulate(rows)(row => (row * 7919) % 4001 - 2000)
  private val values = Array.tabulate(rows)(row => (row * 31) % 503 - 250)
  private val present = Array.tabulate(rows)(row => row % 97 != 0)
  private val filter = "k - k / 3 * 3 <> 0 and v >= 0"

  private def table(columns: WideInput*): Map[String, DistCollection[WideRow]] =
    Map("t" -> DistCollection.ofColumns(columns.toVector, 3))

  private val dense = table(
    WideInput.ints("k", keys),
    WideInput.ints("v", values),
    WideInput.ints("w", values.map(_ * 2)),
  )

  "an int-pair top-N over a filter" should "fold into the take heap and match the row path" in {
    val sql = s"select k, v from t where $filter order by v desc, k limit 100"
    fused(sql, dense) shouldBe true
    val top = run(sql, dense)
    top.size shouldBe 100
    val expected = keys.indices
      .filter(row => keys(row) % 3 != 0 && values(row) >= 0)
      .map(row => (values(row), keys(row)))
      .sortBy((value, key) => (-value, key))
      .take(100)
      .map((value, key) => Vector(Cell.Int32(key), Cell.Int32(value)))
      .toList
    top shouldBe expected
  }

  it should "keep a renamed or swapped select and a limit past the survivors" in {
    fused(s"select v as a, k from t where $filter order by v desc, k limit 7", dense) shouldBe true
    run(s"select v as a, k from t where $filter order by v desc, k limit 7", dense).size shouldBe 7
    fused("select k from t where v > 248 order by v desc, k limit 100000", dense) shouldBe true
    run("select k from t where v > 248 order by v desc, k limit 100000", dense).size shouldBe
      values.count(_ > 248)
  }

  "a null, a third column, or another order" should "keep the staged top-N" in {
    val nulls = table(WideInput.ints("k", keys), WideInput.nullableInts("v", values, present))
    fused("select k, v from t where k > 0 order by v desc, k limit 50", nulls) shouldBe true
    run("select k, v from t where k > 0 order by v desc, k limit 50", nulls).size shouldBe 50
    fused(s"select k, v, w from t where $filter order by v desc, k limit 20", dense) shouldBe false
    run(s"select k, v, w from t where $filter order by v desc, k limit 20", dense)
    fused(s"select k, v from t where $filter order by v, k limit 20", dense) shouldBe false
    run(s"select k, v from t where $filter order by v, k limit 20", dense)
    fused(s"select k, v from t where $filter order by v desc, k limit 20 offset 3", dense) shouldBe
      false
    run(s"select k, v from t where $filter order by v desc, k limit 20 offset 3", dense)
  }

  it should "cut a tie group at the limit boundary like the row path" in {
    // 30000 rows share the top value; the limit of 250 cuts inside that group, so the order
    // within it (k ascending) decides the output.
    val n = 40000
    val ks = Array.tabulate(n)(row => row - 20000)
    val vs = Array.tabulate(n)(row => if row < 30000 then 100 else 50 - row % 50)
    val tied =
      Map(
        "t" -> DistCollection.ofColumns(
          Vector(WideInput.ints("k", ks), WideInput.ints("v", vs)),
          3,
        ),
      )
    val sql = s"select k, v from t where $filter order by v desc, k limit 250"
    fused(sql, tied) shouldBe true
    val expected = (0 until 30000)
      .filter(row => (row - 20000) - (row - 20000) / 3 * 3 != 0)
      .take(250)
      .map(row => Vector(Cell.Int32(row - 20000), Cell.Int32(100)))
      .toList
    run(sql, tied) shouldBe expected
  }

  it should "take every survivor at an equal limit and none from an empty table" in {
    val survivors = keys.indices.filter(row => keys(row) % 3 != 0 && values(row) >= 0)
    val equal = s"select k, v from t where $filter order by v desc, k limit ${survivors.size}"
    run(equal, dense).size shouldBe survivors.size
    val blank = Map(
      "t" -> DistCollection.ofColumns(
        Vector(WideInput.ints("k", Array.empty[Int]), WideInput.ints("v", Array.empty[Int])),
        1,
      ),
    )
    run(s"select k, v from t where $filter order by v desc, k limit 100", blank) shouldBe empty
  }

  it should "run over one and four partitions like the row path" in {
    Vector(1, 4).foreach { parts =>
      val source = Map(
        "t" -> DistCollection.ofColumns(
          Vector(WideInput.ints("k", keys), WideInput.ints("v", values)),
          parts,
        ),
      )
      val sql = s"select k, v from t where $filter order by v desc, k limit 100"
      fused(sql, source) shouldBe true
      run(sql, source).size shouldBe 100
    }
  }

  it should "truncate remainders toward zero for negative keys like Java" in {
    val ks = Array(Int.MinValue, Int.MinValue + 1, -7, -6, -3, -1, 0, 7)
    val vs = Array(9, 8, 7, 6, 5, 4, 3, 2)
    val negatives = Map(
      "t" -> DistCollection.ofColumns(Vector(WideInput.ints("k", ks), WideInput.ints("v", vs)), 1),
    )
    val sql = s"select k, v from t where $filter order by v desc, k limit 100"
    val expected = ks.indices
      .filter(row => ks(row) - ks(row) / 3 * 3 != 0 && vs(row) >= 0)
      .sortBy(row => (-vs(row), ks(row)))
      .map(row => Vector(Cell.Int32(ks(row)), Cell.Int32(vs(row))))
      .toList
    run(sql, negatives) shouldBe expected
  }

  /** Whether the columnar run built a fused take heap (a null still falls back after it). */
  private def fused(sql: String, source: Map[String, DistCollection[WideRow]]): Boolean =
    IntTopN.resetBatchesForTest()
    val _ = cells(sql, source, columnar = true)
    IntTopN.bestCallsForTest > 0

  private def run(sql: String, source: Map[String, DistCollection[WideRow]]): List[Vector[Cell]] =
    val columnar = cells(sql, source, columnar = true)
    columnar shouldBe cells(sql, source, columnar = false)
    columnar

  private def cells(
      sql: String,
      source: Map[String, DistCollection[WideRow]],
      columnar: Boolean,
  ): List[Vector[Cell]] =
    ScarletConf.set(base.copy(columnarExecution = columnar))
    Sql.run(sql, source) match
      case SqlResult.Rows(result) =>
        if columnar then PhysicalPlanner.lower(result.plan).isDefined shouldBe true
        result.collect().toList.map(_.cells)
      case SqlResult.Value(_, _) => fail(s"expected rows: $sql")

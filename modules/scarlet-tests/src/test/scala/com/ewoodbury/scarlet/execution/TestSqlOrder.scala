package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/**
 * A second sort key may descend. A tie keeps the input order. Three or more keys stay on the row
 * sort. A null orders after every present value, and a descending key still puts nulls last.
 */
class TestSqlOrder extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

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

  "two descending keys" should "order the second key down and keep a tie" in {
    run("select id, k, n from t order by k desc, n desc") shouldBe List(
      Vector(Cell.Int32(13), Cell.Utf8("b"), Cell.Int32(2)),
      Vector(Cell.Int32(14), Cell.Utf8("b"), Cell.Int32(1)),
      Vector(Cell.Int32(12), Cell.Utf8("a"), Cell.Int32(3)),
      Vector(Cell.Int32(10), Cell.Utf8("a"), Cell.Int32(1)),
      Vector(Cell.Int32(11), Cell.Utf8("a"), Cell.Int32(1)),
    )
  }

  "a descending first key" should "keep the second key ascending" in {
    run("select id, k, n from t order by k desc, n") shouldBe List(
      Vector(Cell.Int32(14), Cell.Utf8("b"), Cell.Int32(1)),
      Vector(Cell.Int32(13), Cell.Utf8("b"), Cell.Int32(2)),
      Vector(Cell.Int32(10), Cell.Utf8("a"), Cell.Int32(1)),
      Vector(Cell.Int32(11), Cell.Utf8("a"), Cell.Int32(1)),
      Vector(Cell.Int32(12), Cell.Utf8("a"), Cell.Int32(3)),
    )
  }

  "a null order key" should "follow the present values" in {
    val source = Map(
      "t" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("id", Array(0, 1, 2, 3)),
          WideInput.nullableInts("n", Array(1, 1, 1, 0), Array(true, true, true, true)),
          WideInput.nullableStrings("s", Array("a", "", "b", "a"), Array(false, true, true, true)),
        ),
        1,
      ),
    )
    run("select id from t order by s", source) shouldBe List(
      Vector(Cell.Int32(1)),
      Vector(Cell.Int32(3)),
      Vector(Cell.Int32(2)),
      Vector(Cell.Int32(0)),
    )
    run("select id from t order by s desc", source) shouldBe List(
      Vector(Cell.Int32(2)),
      Vector(Cell.Int32(3)),
      Vector(Cell.Int32(1)),
      Vector(Cell.Int32(0)),
    )
    run("select id from t order by n, s desc", source) shouldBe List(
      Vector(Cell.Int32(3)),
      Vector(Cell.Int32(2)),
      Vector(Cell.Int32(1)),
      Vector(Cell.Int32(0)),
    )
    rowsOf("select id from t order by n, s, id", source) shouldBe List(
      Vector(Cell.Int32(3)),
      Vector(Cell.Int32(1)),
      Vector(Cell.Int32(2)),
      Vector(Cell.Int32(0)),
    )
  }

  "three keys" should "break the tie on the last key" in {
    rowsOf("select id, k, n from t order by k, n, id desc") shouldBe List(
      Vector(Cell.Int32(11), Cell.Utf8("a"), Cell.Int32(1)),
      Vector(Cell.Int32(10), Cell.Utf8("a"), Cell.Int32(1)),
      Vector(Cell.Int32(12), Cell.Utf8("a"), Cell.Int32(3)),
      Vector(Cell.Int32(14), Cell.Utf8("b"), Cell.Int32(1)),
      Vector(Cell.Int32(13), Cell.Utf8("b"), Cell.Int32(2)),
    )
  }

  "four keys" should "use the fourth key when the third does not split the tie" in {
    rowsOf("select id, k, n from t order by k, n, k, id desc") shouldBe List(
      Vector(Cell.Int32(11), Cell.Utf8("a"), Cell.Int32(1)),
      Vector(Cell.Int32(10), Cell.Utf8("a"), Cell.Int32(1)),
      Vector(Cell.Int32(12), Cell.Utf8("a"), Cell.Int32(3)),
      Vector(Cell.Int32(14), Cell.Utf8("b"), Cell.Int32(1)),
      Vector(Cell.Int32(13), Cell.Utf8("b"), Cell.Int32(2)),
    )
    rowsOf("select id from t order by k, n, id") shouldBe List(
      Vector(Cell.Int32(10)),
      Vector(Cell.Int32(11)),
      Vector(Cell.Int32(12)),
      Vector(Cell.Int32(14)),
      Vector(Cell.Int32(13)),
    )
  }

  "query 16" should "order a distinct count and then three group keys" in {
    val sql =
      """select brand, typ, psize, count(distinct suppkey) as supplier_cnt
        |from partsupp join part on part.partkey = partsupp.partkey
        |where brand <> 'Brand#45'
        |and typ not like 'MEDIUM POLISHED%'
        |and psize in (1, 2)
        |and suppkey not in (
        |select suppkey from supplier where comment like '%Customer%Complaints%')
        |group by brand, typ, psize
        |order by supplier_cnt desc, brand, typ, psize""".stripMargin
    rowsOf(sql, parts) shouldBe List(
      Vector(Cell.Utf8("Brand#11"), Cell.Utf8("ANODIZED"), Cell.Int32(2), Cell.Int64(2L)),
      Vector(Cell.Utf8("Brand#12"), Cell.Utf8("ANODIZED"), Cell.Int32(2), Cell.Int64(2L)),
      Vector(Cell.Utf8("Brand#12"), Cell.Utf8("PROMO"), Cell.Int32(1), Cell.Int64(1L)),
    )
  }

  /** Columnar and row. The statement's order is the assertion. Three or more keys also lower. */
  private def run(
      sql: String,
      source: Map[String, DistCollection[WideRow]] = tables,
  ): List[Vector[Cell]] =
    val columnar = cells(sql, source, columnar = true, requireShape = true)
    val plain = cells(sql, source, columnar = false, requireShape = false)
    columnar shouldBe plain
    columnar

  /** Three or more keys do not lower. Both flags still return the same rows. */
  private def rowsOf(
      sql: String,
      source: Map[String, DistCollection[WideRow]] = tables,
  ): List[Vector[Cell]] =
    val columnar = cells(sql, source, columnar = true, requireShape = false)
    val plain = cells(sql, source, columnar = false, requireShape = false)
    columnar shouldBe plain
    columnar

  private def cells(
      sql: String,
      source: Map[String, DistCollection[WideRow]],
      columnar: Boolean,
      requireShape: Boolean,
  ): List[Vector[Cell]] =
    ScarletConf.set(base.copy(columnarExecution = columnar))
    Sql.run(sql, source) match
      case SqlResult.Rows(result) =>
        val shape = ColumnarPlanner.lower(result.plan).map(_.shape)
        if requireShape then shape.isDefined shouldBe true
        result.collect().toList.map(_.cells)
      case SqlResult.Value(_, _) => fail(s"expected rows: $sql")

  private def tables: Map[String, DistCollection[WideRow]] =
    Map(
      "t" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("id", Array(10, 11, 12, 13, 14)),
          WideInput.strings("k", Array("a", "a", "a", "b", "b")),
          WideInput.ints("n", Array(1, 1, 3, 2, 1)),
        ),
        1,
      ),
    )

  private def parts: Map[String, DistCollection[WideRow]] =
    Map(
      "part" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("partkey", Array(1, 2, 3, 4, 5, 6)),
          WideInput.strings(
            "brand",
            Array("Brand#12", "Brand#12", "Brand#45", "Brand#13", "Brand#12", "Brand#11"),
          ),
          WideInput.strings(
            "typ",
            Array("PROMO", "PROMO", "PROMO", "MEDIUM POLISHED TIN", "ANODIZED", "ANODIZED"),
          ),
          WideInput.ints("psize", Array(1, 1, 1, 1, 2, 2)),
        ),
        1,
      ),
      "partsupp" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("partkey", Array(1, 1, 2, 5, 5, 3, 4, 6, 6)),
          WideInput.ints("suppkey", Array(10, 11, 10, 12, 13, 10, 14, 20, 21)),
        ),
        1,
      ),
      "supplier" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("suppkey", Array(11)),
          WideInput.strings("comment", Array("Customer Complaints")),
        ),
        1,
      ),
    )

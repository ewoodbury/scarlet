package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/** One exists inequality keeps each matching outer row, including a repeated copy. */
class TestSqlExists extends AnyFlatSpec with Matchers with SqlBatch with SqlFixtureCells:

  "an exists inequality" should "keep a line with another supplier" in {
    run(existsSql) shouldBe List(
      Vector(Cell.Int32(1)),
      Vector(Cell.Int32(1)),
      Vector(Cell.Int32(2)),
      Vector(Cell.Int32(4)),
    )
  }

  "a not exists inequality" should "keep the other lines" in {
    run(notExistsSql) shouldBe List(
      Vector(Cell.Int32(3)),
      Vector(Cell.Int32(5)),
      Vector(Cell.Int32(6)),
      Vector(Cell.Int32(9)),
      Vector(Cell.Int32(10)),
    )
  }

  "a late line" should "be the only inner row that counts" in {
    run(lateSql) shouldBe List(Vector(Cell.Int32(2)))
    run(notLateSql) shouldBe List(
      Vector(Cell.Int32(1)),
      Vector(Cell.Int32(1)),
      Vector(Cell.Int32(3)),
      Vector(Cell.Int32(4)),
      Vector(Cell.Int32(5)),
      Vector(Cell.Int32(6)),
      Vector(Cell.Int32(9)),
      Vector(Cell.Int32(10)),
    )
  }

  "a string inequality" should "match another brand" in {
    val sql =
      """select id from item
        |where exists (select * from part
        |where part.partkey = item.partkey and part.brand <> item.brand)
        |order by id""".stripMargin
    run(sql, brands) shouldBe List(Vector(Cell.Int32(1)), Vector(Cell.Int32(2)))
  }

  "a long inequality" should "match another supplier" in {
    val sql =
      """select id from outerline
        |where exists (select * from lineitem
        |where lineitem.orderkey = outerline.orderkey
        |and lineitem.suppkey <> outerline.suppkey)
        |order by id""".stripMargin
    run(sql, longs) shouldBe List(Vector(Cell.Int64(1L)), Vector(Cell.Int64(2L)))
  }

  "a plain not exists" should "keep an order with no late line" in {
    val sql =
      """select suppkey from supplier
        |where not exists (select * from lineitem
        |where lineitem.suppkey = supplier.suppkey and receipt > commit)
        |order by suppkey""".stripMargin
    run(sql, plain) shouldBe List(Vector(Cell.Int32(2)), Vector(Cell.Int32(3)))
  }

  "a second outer compare" should "name the outer column" in {
    val failed = the[IllegalArgumentException] thrownBy {
      val _ = run(
        """select id from outerline
          |where exists (select * from lineitem
          |where lineitem.orderkey = outerline.orderkey
          |and lineitem.suppkey <> outerline.suppkey
          |and lineitem.receipt <> outerline.suppkey)""".stripMargin,
      )
    }
    failed.getMessage should include("exists needs one outer column")
  }

  "a float inequality" should "name the kind" in {
    val failed = the[IllegalArgumentException] thrownBy {
      val _ = run(
        """select id from item
          |where exists (select * from part
          |where part.partkey = item.partkey and part.qty <> item.qty)""".stripMargin,
        floats,
      )
    }
    failed.getMessage should include("exists inequality")
  }

  "empty sides" should "keep exists false and not exists true" in {
    val outer = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2)),
        WideInput.ints("orderkey", Array(1, 2)),
        WideInput.ints("suppkey", Array(10, 10)),
      ),
      1,
    )
    val emptyInner = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("orderkey", Array.emptyIntArray),
        WideInput.ints("suppkey", Array.emptyIntArray),
      ),
      1,
    )
    val emptyOuter = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array.emptyIntArray),
        WideInput.ints("orderkey", Array.emptyIntArray),
        WideInput.ints("suppkey", Array.emptyIntArray),
      ),
      1,
    )
    val empty = List.empty[Vector[Cell]]
    run(existsSql, Map("outerline" -> outer, "lineitem" -> emptyInner)) shouldBe empty
    run(notExistsSql, Map("outerline" -> outer, "lineitem" -> emptyInner)) shouldBe List(
      Vector(Cell.Int32(1)),
      Vector(Cell.Int32(2)),
    )
    run(existsSql, Map("outerline" -> emptyOuter, "lineitem" -> tables("lineitem"))) shouldBe empty
    run(notExistsSql, Map("outerline" -> emptyOuter, "lineitem" -> tables("lineitem"))) shouldBe
      empty
  }

  "grouped distinct over join output" should "count per key with nulls and duplicates" in {
    val orders = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array(1, 1, 2, 3, 4)),
        WideInput.ints("id", Array(10, 11, 12, 13, 14)),
      ),
      1,
    )
    val lines = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array(1, 1, 2, 2, 3)),
        WideInput.nullableInts(
          "v",
          Array(10, 10, 20, 0, 0),
          Array(true, true, true, false, false),
        ),
      ),
      1,
    )
    val sql =
      """select orders.k, count(distinct lines.v) as c
        |from orders join lines on orders.k = lines.k
        |group by orders.k order by orders.k""".stripMargin
    run(sql, Map("orders" -> orders, "lines" -> lines)) shouldBe List(
      Vector(Cell.Int32(1), Cell.Int64(1L)),
      Vector(Cell.Int32(2), Cell.Int64(1L)),
      Vector(Cell.Int32(3), Cell.Int64(0L)),
    )
  }

  private val existsSql: String =
    """select id from outerline
      |where exists (select * from lineitem
      |where lineitem.orderkey = outerline.orderkey
      |and lineitem.suppkey <> outerline.suppkey)
      |order by id""".stripMargin

  private val notExistsSql: String =
    """select id from outerline
      |where not exists (select * from lineitem
      |where lineitem.orderkey = outerline.orderkey
      |and lineitem.suppkey <> outerline.suppkey)
      |order by id""".stripMargin

  private val lateSql: String =
    """select id from outerline
      |where exists (select * from lineitem
      |where lineitem.orderkey = outerline.orderkey
      |and lineitem.suppkey <> outerline.suppkey
      |and lineitem.receipt > lineitem.commit)
      |order by id""".stripMargin

  private val notLateSql: String =
    """select id from outerline
      |where not exists (select * from lineitem
      |where lineitem.orderkey = outerline.orderkey
      |and lineitem.suppkey <> outerline.suppkey
      |and lineitem.receipt > lineitem.commit)
      |order by id""".stripMargin

  protected def tables: Map[String, Dataset[Row]] =
    Map(
      "outerline" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("id", Array(1, 1, 2, 3, 4, 5, 6, 9, 10)),
          WideInput.ints("orderkey", Array(1, 1, 1, 2, 3, 4, 5, 1, 7)),
          WideInput.nullableInts(
            "suppkey",
            Array(10, 10, 20, 10, 10, 0, 10, 0, 10),
            Array(true, true, true, true, true, false, true, false, true),
          ),
        ),
        1,
      ),
      "lineitem" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("orderkey", Array(1, 1, 1, 2, 3, 7)),
          WideInput.nullableInts(
            "suppkey",
            Array(10, 20, 0, 10, 30, 0),
            Array(true, true, false, true, true, false),
          ),
          WideInput.ints("receipt", Array(2, 1, 9, 5, 1, 4)),
          WideInput.ints("commit", Array(1, 3, 1, 1, 4, 1)),
        ),
        1,
      ),
    )

  private def brands: Map[String, Dataset[Row]] =
    Map(
      "item" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("id", Array(1, 2, 3)),
          WideInput.ints("partkey", Array(1, 1, 2)),
          WideInput.strings("brand", Array("A", "B", "A")),
        ),
        1,
      ),
      "part" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("partkey", Array(1, 1, 2)),
          WideInput.strings("brand", Array("A", "B", "A")),
        ),
        1,
      ),
    )

  private def longs: Map[String, Dataset[Row]] =
    Map(
      "outerline" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.longs("id", Array(1L, 2L)),
          WideInput.longs("orderkey", Array(1L, 1L)),
          WideInput.longs("suppkey", Array(10L, 10L)),
        ),
        1,
      ),
      "lineitem" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.longs("orderkey", Array(1L, 1L)),
          WideInput.longs("suppkey", Array(10L, 20L)),
        ),
        1,
      ),
    )

  private def plain: Map[String, Dataset[Row]] =
    Map(
      "supplier" -> DatasetPlans.ofColumns(
        Vector(WideInput.ints("suppkey", Array(1, 2, 3))),
        1,
      ),
      "lineitem" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("suppkey", Array(1, 2)),
          WideInput.ints("commit", Array(1, 3)),
          WideInput.ints("receipt", Array(2, 3)),
        ),
        1,
      ),
    )

  private def floats: Map[String, Dataset[Row]] =
    Map(
      "item" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("id", Array(1)),
          WideInput.ints("partkey", Array(1)),
          WideInput.doubles("qty", Array(1.5)),
        ),
        1,
      ),
      "part" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("partkey", Array(1)),
          WideInput.doubles("qty", Array(2.5)),
        ),
        1,
      ),
    )

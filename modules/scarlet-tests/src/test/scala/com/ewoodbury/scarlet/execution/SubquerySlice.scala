package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, LikeMatch, WideInput}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}
import com.ewoodbury.scarlet.support.Check

/**
 * TPC-H 16, 17, 18, 20, and 21 on a few rows. Each result is the row fold of that reduced query.
 */
object SubquerySlice:

  def failures(): List[String] =
    val saved = EngineConfig.get
    try
      List(
        agree("query 16", q16Sql, q16Tables(), Vector(1), q16Fold()),
        agree("query 17", q17Sql, q17Tables(), Vector(4, 5), q17Fold()),
        agree("query 18", q18Sql, q18Tables(), Vector(1, 3), q18Fold()),
        agree("query 20", q20Sql, q20Tables(), Vector(1, 3), q20Fold()),
        agree("query 21", q21Sql, q21Tables(), Vector(2, 4), q21Fold()),
      ).flatten
    finally EngineConfig.set(saved)

  private val partitions: Int = 2

  private val q16Sql: String =
    """select suppkey from supplier
      |where comment not like '%Customer%Complaints%'
      |and suppkey not in (select suppkey from partsupp)""".stripMargin

  private val q17Sql: String =
    """select id from line
      |where quantity < (
      |select 0.2 * avg(hist.quantity) from hist
      |where hist.part = line.part)""".stripMargin

  private val q18Sql: String =
    """select orderkey from orders
      |where orderkey in (
      |select orderkey from lineitem
      |group by orderkey
      |having sum(qty) > 10)""".stripMargin

  private val q20Sql: String =
    """select suppkey from supplier
      |where suppkey in (
      |select partsupp.suppkey from partsupp
      |where partsupp.suppkey = supplier.suppkey and availqty > 5)""".stripMargin

  private val q21Sql: String =
    """select suppkey from supplier
      |where not exists (
      |select * from lineitem
      |where lineitem.suppkey = supplier.suppkey and receipt > commit)""".stripMargin

  private def q16Tables(): Map[String, Dataset[Row]] =
    Map(
      "supplier" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("suppkey", Array(1, 2, 4)),
          WideInput.strings("comment", Array("ready", "ready", "Customer Complaints")),
        ),
        partitions,
      ),
      "partsupp" -> ints("suppkey", Array(2, 2, 3)),
    )

  private def q17Tables(): Map[String, Dataset[Row]] =
    Map(
      "line" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("id", Array(0, 1, 2, 3, 4, 5, 6, 7)),
          WideInput.ints("part", Array(1, 1, 1, 2, 2, 2, 3, 4)),
          WideInput.ints("quantity", Array(10, 10, 10, 10, 0, 0, 5, 1)),
        ),
        partitions,
      ),
      "hist" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("part", Array(1, 1, 1, 2, 2, 2, 3, 4)),
          WideInput.nullableInts(
            "quantity",
            Array(10, 10, 10, 10, 0, 0, 5, 0),
            Array(true, true, true, true, true, true, true, false),
          ),
        ),
        partitions,
      ),
    )

  private def q18Tables(): Map[String, Dataset[Row]] =
    Map(
      "orders" -> ints("orderkey", Array(1, 2, 3)),
      "lineitem" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("orderkey", Array(1, 1, 2, 3)),
          WideInput.ints("qty", Array(6, 6, 3, 11)),
        ),
        partitions,
      ),
    )

  private def q20Tables(): Map[String, Dataset[Row]] =
    Map(
      "supplier" -> ints("suppkey", Array(1, 2, 3, 4)),
      "partsupp" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("suppkey", Array(1, 1, 2, 3, 4)),
          WideInput.nullableInts(
            "availqty",
            Array(10, 1, 3, 9, 0),
            Array(true, true, true, true, false),
          ),
        ),
        partitions,
      ),
    )

  private def q21Tables(): Map[String, Dataset[Row]] =
    Map(
      "supplier" -> ints("suppkey", Array(1, 2, 3, 4)),
      "lineitem" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("suppkey", Array(1, 1, 2, 3)),
          WideInput.longs("commit", Array(1L, 5L, 3L, 1L)),
          WideInput.longs("receipt", Array(2L, 4L, 3L, 4L)),
        ),
        partitions,
      ),
    )

  private def q16Fold(): Vector[Int] =
    val blocked = Set(2, 3)
    Vector((1, "ready"), (2, "ready"), (4, "Customer Complaints")).flatMap { case (key, comment) =>
      if !blocked.contains(key) && !LikeMatch.matches(comment, "%Customer%Complaints%") then
        Some(key)
      else None
    }

  private def q17Fold(): Vector[Int] =
    val parts = Vector(1, 1, 1, 2, 2, 2, 3, 4)
    val lineQty = Vector(10, 10, 10, 10, 0, 0, 5, 1)
    val histQty = Vector(Some(10), Some(10), Some(10), Some(10), Some(0), Some(0), Some(5), None)
    val byPart = parts.zip(histQty).groupBy { case (part, _) => part }
    lineQty.zipWithIndex.flatMap { case (quantity, index) =>
      val part = parts
        .lift(index)
        .getOrElse(
          throw new IllegalArgumentException(s"query 17 row $index"),
        )
      val group = byPart.getOrElse(part, Vector.empty[(Int, Option[Int])])
      val present = group.flatMap { case (_, value) => value }
      val bound =
        if present.isEmpty then None
        else Some(0.2 * present.map(_.toDouble).sum / group.size.toDouble)
      bound match
        case Some(limit) if quantity.toDouble < limit => Some(index)
        case _ => None
    }

  private def q18Fold(): Vector[Int] =
    val lines = Vector((1, 6), (1, 6), (2, 3), (3, 11))
    val sums = lines.groupBy { case (key, _) => key }.map { case (key, rows) =>
      key -> rows.map { case (_, qty) => qty }.sum
    }
    Vector(1, 2, 3).filter { key =>
      sums.get(key) match
        case Some(total) => total > 10
        case None => false
    }

  private def q20Fold(): Vector[Int] =
    val rows = Vector((1, Some(10)), (1, Some(1)), (2, Some(3)), (3, Some(9)), (4, None))
    val matched = rows.flatMap { case (key, qty) =>
      qty match
        case Some(value) if value > 5 => Some(key)
        case _ => None
    }.toSet
    Vector(1, 2, 3, 4).filter(key => matched.contains(key))

  private def q21Fold(): Vector[Int] =
    val lines = Vector((1, 1L, 2L), (1, 5L, 4L), (2, 3L, 3L), (3, 1L, 4L))
    val late = lines.flatMap { case (key, commit, receipt) =>
      if receipt > commit then Some(key) else None
    }.toSet
    Vector(1, 2, 3, 4).filterNot(key => late.contains(key))

  private def agree(
      name: String,
      sql: String,
      tables: Map[String, Dataset[Row]],
      pinned: Vector[Int],
      folded: Vector[Int],
  ): Option[String] =
    if !Check.same(folded, pinned) then Some(s"$name fold $folded pinned $pinned")
    else
      val columnar = read(name, sql, tables, columnar = true)
      val rows = read(name, sql, tables, columnar = false)
      if !Check.same(columnar, folded) then Some(s"$name columnar $columnar fold $folded")
      else if !Check.same(rows, folded) then Some(s"$name rows $rows fold $folded")
      else None

  private def read(
      name: String,
      sql: String,
      tables: Map[String, Dataset[Row]],
      columnar: Boolean,
  ): Vector[Int] =
    EngineConfig.set(EngineConfig.get.copy(columnarExecution = columnar))
    Sql.run(sql, tables) match
      case QueryResult.Rows(found) =>
        if columnar && PhysicalPlanner.lower(found.plan).isEmpty then
          throw new IllegalArgumentException(s"$name did not lower")
        found.collect().toVector.map(intOf).sorted
      case QueryResult.Value(Some(_), _) =>
        throw new IllegalArgumentException(s"$name expected rows")
      case QueryResult.Value(None, _) =>
        throw new IllegalArgumentException(s"$name expected rows")
  private def intOf(row: Row): Int = row.cells.headOption match
    case Some(Cell.Int32(value)) => value
    case _ => throw new IllegalArgumentException("expected an int column")

  private def ints(name: String, values: Array[Int]): Dataset[Row] =
    DatasetPlans.ofColumns(Vector(WideInput.ints(name, values)), partitions)

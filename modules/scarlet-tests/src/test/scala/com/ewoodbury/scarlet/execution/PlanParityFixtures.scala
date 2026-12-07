package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*

/** Shared small tables for [[TestPlanParity]]. */
private[execution] object PlanParityFixtures:

  def sales: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.ints("k", Array(1, 1, 2, 2, 3, 4)),
        WideInput.ints("q", Array(10, 1, 4, 5, 7, 8)),
      ),
      PlanParityChecksums.SourcePartitions,
    )

  def salesPairs: DistCollection[(Int, Int)] =
    DistCollection(
      Seq(1 -> 10, 1 -> 1, 2 -> 4, 2 -> 5, 3 -> 7, 4 -> 8),
      PlanParityChecksums.SourcePartitions,
    )

  def priced: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3, 4)),
        WideInput.ints("price", Array(10, 4, 7, 8)),
        WideInput.ints("discount", Array(2, 5, 1, 3)),
      ),
      PlanParityChecksums.SourcePartitions,
    )

  def pricedPairs: DistCollection[(Int, Int)] =
    DistCollection(Seq(10 -> 2, 4 -> 5, 7 -> 1, 8 -> 3), PlanParityChecksums.SourcePartitions)

  def left: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.ints("k", Array(1, 1, 2, 2)),
        WideInput.ints("q", Array(10, 1, 4, 8)),
      ),
      PlanParityChecksums.SourcePartitions,
    )

  def right: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.ints("k", Array(1, 2, 2)),
        WideInput.ints("p", Array(100, 5, 0)),
      ),
      PlanParityChecksums.SourcePartitions,
    )

  def leftPairs: DistCollection[(Int, Int)] =
    DistCollection(Seq(1 -> 10, 1 -> 1, 2 -> 4, 2 -> 8), PlanParityChecksums.SourcePartitions)

  def rightPairs: DistCollection[(Int, Int)] =
    DistCollection(Seq(1 -> 100, 2 -> 5, 2 -> 0), PlanParityChecksums.SourcePartitions)

  def wideFilter: DistCollection[WideRow] =
    sales.filterColumn(1, ColumnCompare(CompareOp.Ge, ColumnLiteral.Int32(5)))

  def typedFilter: DistCollection[(Int, Int)] =
    salesPairs.filterValues((quantity: Int) => quantity >= 5)

  def wideProject: DistCollection[WideRow] =
    priced.projectColumns(Vector((0, "id"), (1, "price")))

  def wideCompute: DistCollection[WideRow] =
    priced
      .compute(ColumnExpr.Mul(1, 2), "revenue")
      .projectColumns(Vector((1, "price"), (3, "revenue")))

  def typedProduct: DistCollection[(Int, Int)] =
    pricedPairs.map { case (price, discount) => price -> (price * discount) }

  def wideJoin: DistCollection[WideRow] =
    left.joinColumns(right, 0, 0)

  def typedJoin: DistCollection[(Int, (Int, Int))] =
    leftPairs.join(rightPairs)

  def wideGroup: DistCollection[WideRow] =
    sales.groupColumns(0, 1)

  def typedGroup: DistCollection[(Int, Int, Long)] =
    salesPairs.countSumByKey

  def wideSort: DistCollection[WideRow] =
    sales.sortColumn(0, descending = false)

  def typedSort: DistCollection[(Int, Int)] =
    salesPairs.sortByIntKey

  def wideLimit: DistCollection[WideRow] =
    wideSort.limitColumns(3)

  def tables: Map[String, DistCollection[WideRow]] =
    Map("sales" -> sales, "priced" -> priced, "lefts" -> left, "rights" -> right)

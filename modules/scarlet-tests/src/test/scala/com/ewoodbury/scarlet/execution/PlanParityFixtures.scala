package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{
  ColumnCompare,
  ColumnExpr,
  ColumnLiteral,
  CompareOp,
  WideInput,
}

/** Shared small tables for [[TestPlanParity]]. */
private[execution] object PlanParityFixtures:

  def sales: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array(1, 1, 2, 2, 3, 4)),
        WideInput.ints("q", Array(10, 1, 4, 5, 7, 8)),
      ),
      PlanParityChecksums.SourcePartitions,
    )

  def salesPairs: Dataset[(Int, Int)] =
    DatasetPlans.fromIterable(
      Seq(1 -> 10, 1 -> 1, 2 -> 4, 2 -> 5, 3 -> 7, 4 -> 8),
      PlanParityChecksums.SourcePartitions,
    )

  def priced: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3, 4)),
        WideInput.ints("price", Array(10, 4, 7, 8)),
        WideInput.ints("discount", Array(2, 5, 1, 3)),
      ),
      PlanParityChecksums.SourcePartitions,
    )

  def pricedPairs: Dataset[(Int, Int)] =
    DatasetPlans.fromIterable(
      Seq(10 -> 2, 4 -> 5, 7 -> 1, 8 -> 3),
      PlanParityChecksums.SourcePartitions,
    )

  def left: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array(1, 1, 2, 2)),
        WideInput.ints("q", Array(10, 1, 4, 8)),
      ),
      PlanParityChecksums.SourcePartitions,
    )

  def right: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array(1, 2, 2)),
        WideInput.ints("p", Array(100, 5, 0)),
      ),
      PlanParityChecksums.SourcePartitions,
    )

  def leftPairs: Dataset[(Int, Int)] =
    DatasetPlans.fromIterable(
      Seq(1 -> 10, 1 -> 1, 2 -> 4, 2 -> 8),
      PlanParityChecksums.SourcePartitions,
    )

  def rightPairs: Dataset[(Int, Int)] =
    DatasetPlans.fromIterable(Seq(1 -> 100, 2 -> 5, 2 -> 0), PlanParityChecksums.SourcePartitions)

  def wideFilter: Dataset[Row] =
    sales.filterColumn(1, ColumnCompare(CompareOp.Ge, ColumnLiteral.Int32(5)))

  def typedFilter: Dataset[(Int, Int)] =
    salesPairs.filterValues((quantity: Int) => quantity >= 5)

  def wideProject: Dataset[Row] =
    priced.projectColumns(Vector((0, "id"), (1, "price")))

  def wideCompute: Dataset[Row] =
    priced
      .compute(ColumnExpr.Mul(1, 2), "revenue")
      .projectColumns(Vector((1, "price"), (3, "revenue")))

  def typedProduct: Dataset[(Int, Int)] =
    pricedPairs.map { case (price, discount) => price -> (price * discount) }

  def wideJoin: Dataset[Row] =
    left.joinColumns(right, 0, 0)

  def typedJoin: Dataset[(Int, (Int, Int))] =
    leftPairs.join(rightPairs)

  def wideGroup: Dataset[Row] =
    sales.groupColumns(0, 1)

  def typedGroup: Dataset[(Int, Int, Long)] =
    salesPairs.countSumByKey

  def wideSort: Dataset[Row] =
    sales.sortColumn(0, descending = false)

  def typedSort: Dataset[(Int, Int)] =
    salesPairs.sortByIntKey

  def wideLimit: Dataset[Row] =
    wideSort.limitColumns(3)

  def tables: Map[String, Dataset[Row]] =
    Map("sales" -> sales, "priced" -> priced, "lefts" -> left, "rights" -> right)

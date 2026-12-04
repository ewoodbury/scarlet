package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.{ColumnBatch, WideBatch, WideUnique}
import com.ewoodbury.scarlet.core.*

/**
 * INTERSECT or EXCEPT of already-encoded column batches, then one partition, matching [[WideRun]].
 *
 * Nulls in a column compare equal. Distinct INTERSECT keeps first-seen left rows that appear on
 * the right. Distinct EXCEPT keeps first-seen left rows that do not. `all` keeps or subtracts
 * copies by multiplicity. This does not spill.
 */
private[execution] object ColumnSetOp:

  def intersect(
      left: Seq[Partition[_]],
      right: Seq[Partition[_]],
      query: QueryContext,
      all: Boolean,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    run(left, right, query, present = true, all)

  def except(
      left: Seq[Partition[_]],
      right: Seq[Partition[_]],
      query: QueryContext,
      all: Boolean,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    run(left, right, query, present = false, all)

  private def run(
      left: Seq[Partition[_]],
      right: Seq[Partition[_]],
      query: QueryContext,
      present: Boolean,
      all: Boolean,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    val fields = schemaOf(left, right)
    val leftInput = batchesOrEmpty(left, fields)
    val rightInput = batchesOrEmpty(right, fields)
    val _ = query
    val batch =
      if present then WideUnique.intersect(leftInput, rightInput, all)
      else WideUnique.except(leftInput, rightInput, all)
    Seq(Partition(Seq(WideColumnExchange.ColumnSlice(fields, batch))))

  private def schemaOf(left: Seq[Partition[_]], right: Seq[Partition[_]]): Vector[ColumnField] =
    schemaOf(left)
      .orElse(schemaOf(right))
      .getOrElse(throw new IllegalStateException("wide set op has no schema"))

  private def schemaOf(parts: Seq[Partition[_]]): Option[Vector[ColumnField]] =
    parts.iterator
      .flatMap(WideColumnExchange.slicesOf)
      .map(_.fields)
      .find(_.nonEmpty)

  private def batchesOrEmpty(
      parts: Seq[Partition[_]],
      fields: Vector[ColumnField],
  ): Seq[ColumnBatch] =
    val batches = parts.iterator.flatMap(WideColumnExchange.slicesOf).map(_.batch).toVector
    if batches.isEmpty then Seq(emptyBatch(fields)) else batches

  private def emptyBatch(fields: Vector[ColumnField]): ColumnBatch =
    WideBatch.encode(WidePack.toColumns(Vector.empty, fields))

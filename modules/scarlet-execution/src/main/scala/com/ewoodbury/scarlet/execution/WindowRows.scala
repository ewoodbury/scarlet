package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.{WideBatch, WideWindow}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * The row window [[PhysicalPlanner]] runs when a window does not lower.
 *
 * Rows are packed and ranked with [[WideWindow.rank]]. A columnar window uses
 * [[PhysicalOp.WideWindow]] instead. Both paths append one column per call.
 */
@SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf", "org.wartremover.warts.Any"))
private[execution] object WindowRows:

  def rank[A](
      parts: Seq[Partition[A]],
      partitions: Vector[Int],
      keys: Vector[SortKey],
      calls: Vector[WindowCall],
      frame: WindowFrame,
  ): Seq[Partition[A]] =
    val rows = parts.iterator.flatMap { part =>
      part.data match
        case columns: WideColumns => columns.iterator
        case other => WidePack.rowsOf(other)
    }.toVector
    val fields = WidePack.fieldsFromParts(parts).orElse(rows.headOption.map(_.fields))
    fields match
      case None if rows.isEmpty =>
        Seq(Partition(Vector.empty[A]))
      case None =>
        throw new IllegalStateException("window has no schema")
      case Some(known) =>
        val out = known ++ calls.map(call => WindowFn.fieldOf(call, known))
        val estimate = WideOrderSpill.retainedBytes(rows.size, out.size)
        val decoded = PhysicalPlanner.activeQueryContext.memory.withReservation(estimate) {
          val batch = WideWindow.rank(
            Seq(WideBatch.encode(WidePack.toColumns(rows, known))),
            partitions,
            keys,
            calls,
            frame,
          )
          WideBatch.decode(batch, out)
        }
        Seq(Partition(decoded.asInstanceOf[Seq[A]]))

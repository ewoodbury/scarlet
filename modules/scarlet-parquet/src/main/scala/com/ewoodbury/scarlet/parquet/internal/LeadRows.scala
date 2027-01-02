package com.ewoodbury.scarlet.parquet.internal

import com.ewoodbury.scarlet.core.internal.{TextLeadGate, WideInput}

/**
 * Keeps the rows a top-n lead gate has not rejected. The gate runs while plain text is added, and
 * again here for a fixed-width lead, whose values are already in the buffer. A full heap has
 * `limit` better values on this thread, so an absent lead sorts after the top.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.Null"))
private[parquet] object LeadRows:

  def emit(buffers: Vector[ColumnBuffer]): Option[Vector[WideInput]] =
    val rows = buffers.headOption.fold(0)(_.rows)
    if rows == 0 then None
    else
      kept(buffers) match
        case None => Some(buffers.map(_.input))
        case Some((_, count)) if count == 0 => None
        case Some((_, count)) if count == rows => Some(buffers.map(_.input))
        case Some((ids, count)) => Some(buffers.map(_.select(ids, count)))

  /** Row ids to keep, or none when this batch is not gated. */
  private def kept(buffers: Vector[ColumnBuffer]): Option[(Array[Int], Int)] =
    val spec = TextLeadGate.current
    if spec eq null then None
    else
      var found: ColumnBuffer = null
      val iterator = buffers.iterator
      while (found eq null) && iterator.hasNext do
        val buffer = iterator.next()
        if buffer.name == spec.column then found = buffer
      found match
        case null => None
        case ints: IntValueBuffer => Some(ints.leadIds(TextLeadGate.bind(spec)))
        case values: ValueBuffer if TextLeadGate.full => Some(values.presentIds())
        case _ => None

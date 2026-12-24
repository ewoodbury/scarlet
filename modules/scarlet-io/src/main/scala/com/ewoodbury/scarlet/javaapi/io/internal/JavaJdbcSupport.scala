package com.ewoodbury.scarlet.javaapi.io.internal

import scala.util.control.NonFatal

import com.ewoodbury.scarlet.core.{ColumnarBatch, ColumnarCursor}
import com.ewoodbury.scarlet.javaapi.{Columns, Row, TableSource}

private[scarlet] final class ResultSetSource(core: com.ewoodbury.scarlet.core.TableSource)
    extends TableSource:

  private val cols = new Columns(core.schema)

  def columns(): Columns = cols

  def read(projection: Array[String], limit: java.lang.Long): java.util.Iterator[Array[Object]] =
    val selected = Option(projection).map(_.toSeq)
    val cap = Option(limit).map(_.longValue)
    new RowIterator(core.scan(selected, cap))

/**
 * Turns the core columnar batches into Java rows, one batch at a time, and closes the cursor (and
 * therefore the result set) when exhausted, stopped early, or failed.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] final class RowIterator(cursor: ColumnarCursor)
    extends java.util.Iterator[Array[Object]]
    with AutoCloseable:

  private var batch: Option[ColumnarBatch] = None
  private var index: Int = 0
  private var closed: Boolean = false

  def hasNext(): Boolean =
    if closed then false
    else if batch.exists(index < _.length) then true
    else advance()

  def next(): Array[Object] =
    if !hasNext() then throw new NoSuchElementException("the result set iterator is exhausted")
    val current = batch.getOrElse(
      throw new NoSuchElementException("the result set iterator is exhausted"),
    )
    val values = Row.valuesOf(current, index)
    index += 1
    values

  def close(): Unit =
    if !closed then
      closed = true
      batch = None
      cursor.close()

  private def advance(): Boolean =
    var found = batch.exists(index < _.length)
    while !found && !closed do
      try
        if cursor.hasNext then
          val nextBatch = cursor.next()
          batch = Some(nextBatch)
          index = 0
          found = index < nextBatch.length
        else
          close()
          found = false
      catch
        case NonFatal(error) =>
          try close()
          catch case NonFatal(closing) => error.addSuppressed(closing)
          throw error
    found

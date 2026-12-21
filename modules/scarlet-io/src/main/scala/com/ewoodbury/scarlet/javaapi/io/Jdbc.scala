package com.ewoodbury.scarlet.javaapi.io

import scala.util.control.NonFatal

import com.ewoodbury.scarlet.core.{ColumnarBatch, ColumnarCursor}
import com.ewoodbury.scarlet.io.Jdbc as ScalaJdbc
import com.ewoodbury.scarlet.javaapi.{Batch, Columns, TableSource}

/**
 * JDBC for Java hosts: a [[com.ewoodbury.scarlet.javaapi.TableSource]] over an open
 * `java.sql.ResultSet`, so `Table.from(Jdbc.source(rs))` reads the result set lazily. It takes
 * ownership of the result set and closes it when the scan completes, stops early, or fails. The
 * result set is forward-only, so the source scans once.
 *
 * The schema and value mapping follow [[com.ewoodbury.scarlet.io.Jdbc]]: every supported JDBC type
 * maps to its Scarlet column kind, SQL NULL is a null cell, projection reads only the projected
 * columns, and `limit` stops pulling at that row count.
 */
object Jdbc:

  /** A lazy table source over `resultSet`, which this source takes ownership of and closes. */
  def source(resultSet: java.sql.ResultSet): TableSource =
    new ResultSetSource(ScalaJdbc.source(resultSet))

private final class ResultSetSource(core: com.ewoodbury.scarlet.core.TableSource)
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
private final class RowIterator(cursor: ColumnarCursor)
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
    val row = Batch.Access.rowOf(current, index)
    index += 1
    row.values()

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

package com.ewoodbury.scarlet.io.internal

import java.sql.{ResultSet, SQLException}

import scala.util.control.NonFatal

/**
 * The chunked JDBC read: an iterator of column chunks, each holding at most `chunkRows` rows. Rows
 * are pulled from the result set on demand, one chunk at a time, into the shared column builders;
 * `next` finalizes one chunk and resets the builders for the next. A `limit` stops pulling after
 * that many rows, and a projected column is the only kind read for each row.
 *
 * The iterator closes the result set at the end of the stream, when the limit is reached, on
 * [[close]], and on a read failure. After [[close]] the iterator refuses further reads.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[io] final class JdbcBatches(
    resultSet: ResultSet,
    builders: Vector[ColumnBuilder],
    readers: Vector[ResultSet => Unit],
    chunkRows: Int,
    limit: Option[Long],
) extends ChunkedBatches:

  private val limited: Boolean = limit.isDefined
  private val readerArray: Array[ResultSet => Unit] = readers.toArray
  private var remaining: Long = limit.getOrElse(Long.MaxValue)
  private var pulled = 0L
  private var endOfStream = false
  private var resultSetClosed = false

  protected def closeSource(): Unit = closeResultSet()

  private def closeResultSet(): Unit =
    if !resultSetClosed then
      resultSetClosed = true
      resultSet.close()

  protected def fill(): Unit =
    builders.foreach(_.reset())
    var rows = 0
    try
      while !endOfStream && rows < chunkRows && remaining > 0L do
        if resultSet.next() then
          var index = 0
          while index < readerArray.length do
            readerArray(index)(resultSet)
            index += 1
          rows += 1
          pulled += 1L
          if limited then remaining -= 1L
        else endOfStream = true
      if remaining <= 0L then endOfStream = true
    catch
      case error: SQLException =>
        try close()
        catch case NonFatal(closing) => error.addSuppressed(closing)
        throw new SQLException(
          s"JDBC read failed while pulling row ${pulled + 1}: ${error.getMessage}",
          error,
        )
      case NonFatal(error) =>
        try close()
        catch case NonFatal(closing) => error.addSuppressed(closing)
        throw error
    publish(rows) {
      val batch = builders.map(_.input)
      if endOfStream then closeResultSet()
      batch
    }

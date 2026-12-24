package com.ewoodbury.scarlet.io.internal

import java.io.InputStream

import com.ewoodbury.scarlet.api.internal.SchemaProjection
import com.ewoodbury.scarlet.core.{ColumnField, ColumnarCursor, TableSource}

/**
 * A [[com.ewoodbury.scarlet.core.TableSource]] that opens a stream on each scan and hands it to
 * `read`.
 *
 * `read` takes ownership of the stream: it closes it when the cursor closes, and when opening the
 * cursor fails. A failure before `read` returns still closes the stream here.
 */
private[io] final class StreamTableSource(
    val schema: Vector[ColumnField],
    open: () => InputStream,
    read: (InputStream, Option[Vector[String]], Option[Long]) => ColumnarCursor,
) extends TableSource:

  def scan(projection: Option[Seq[String]], limit: Option[Long]): ColumnarCursor =
    val names = SchemaProjection.names(schema, projection)
    limit.foreach { rows =>
      require(rows >= 0L, s"limit $rows must not be negative")
    }
    val in = open()
    try read(in, names, limit)
    catch case error => Closeables.closeAfterFailure(in, error)

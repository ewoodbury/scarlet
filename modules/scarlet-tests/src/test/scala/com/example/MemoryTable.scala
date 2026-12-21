package com.example

import com.ewoodbury.scarlet.api.Column
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind, ColumnarCursor, TableSource}

/** An in-memory table implemented outside `com.ewoodbury.scarlet`. */
final class MemoryTable(val pairs: Vector[(Int, String)]) extends TableSource:

  val schema: Vector[ColumnField] = Vector(
    ColumnField("a", ColumnKind.Int32),
    ColumnField("b", ColumnKind.Utf8),
  )

  def scan(projection: Option[Seq[String]], limit: Option[Long]): ColumnarCursor =
    val names = projection.map(_.toVector).getOrElse(schema.map(_.name))
    val kept = limit match
      case Some(rows) if rows < pairs.length.toLong => pairs.take(rows.toInt)
      case _ => pairs
    val columns = names.map {
      case "a" => Column.int32("a", kept.map(_._1).toArray)
      case "b" => Column.utf8("b", kept.map(_._2).toArray)
      case other =>
        throw new IllegalArgumentException(s"column $other is not in the table")
    }
    ColumnarCursor.of(Vector(Column.batch(columns)))

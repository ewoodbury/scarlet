package com.ewoodbury.scarlet.execution

import java.util.IdentityHashMap

import com.ewoodbury.scarlet.columnar.internal.{Column, ColumnBatch, DictUtf8Column, WideBatch}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * Turns column batches into rows and reserves what the rows take, a batch at a time, before they
 * are made. A row is several objects for each value, so the rows of a result often take more than
 * all of the query before them. They are given back when the caller gets them.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.Null"))
private[execution] final class ResultRows private (memory: MemoryAccount):
  private val texts = new IdentityHashMap[Texts, Texts]
  private var bytes = 0L
  private var reserved = 0L

  def of(fields: Vector[ColumnField], batch: ColumnBatch): Vector[Row] =
    if fields.isEmpty || batch.length == 0 then Vector.empty[Row]
    else
      grow(
        batch.length * ResultRows.rowBytes(fields.size) +
          fields
            .lazyZip(batch.columns)
            .map((field, column) => cells(field, column, batch.length))
            .sum,
      )
      WideBatch.decode(batch, fields)

  /** The rows of a decoded scan batch, which needs no encoding first. */
  def of(table: WideColumns): Vector[Row] =
    grow(
      table.length * ResultRows.rowBytes(table.fields.size) +
        table.read.iterator.flatten.map(cells).sum,
    )
    table.rows

  /** A small result is not worth the count. */
  private def grow(more: Long): Unit =
    bytes += more
    if bytes > ResultRows.Uncounted then
      val _ = memory.reserve(bytes - reserved)
      reserved = bytes

  private def cells(field: ColumnField, column: Column, rows: Int): Long =
    val present = ResultRows.count(rows)(column.isValid)
    val behind = column match
      case c: DictUtf8Column => strings(c.texts, present)
      case _ => 0L
    present * ResultRows.cellBytes(field.kind) + behind

  private def cells(column: WideColumn): Long =
    val present = ResultRows.count(column.length)(column.isPresent)
    val behind = column match
      case c: WideUtf8 => c.coded.fold(0L)(view => strings(view.texts, present))
      case _ => 0L
    present * ResultRows.cellBytes(column.field.kind) + behind

  /** The strings that the cells make. Each entry of a dictionary becomes one string. */
  private def strings(found: Texts, reads: Long): Long =
    if texts.put(found, found) eq null then
      found.unmade(math.min(reads, Int.MaxValue.toLong).toInt)
    else 0L

@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[execution] object ResultRows:

  private inline def count(rows: Int)(inline present: Int => Boolean): Long =
    var found = 0L
    var row = 0
    while row < rows do
      if present(row) then found += 1L
      row += 1
    found

  private val Uncounted = 64L << 10

  def scoped[A](memory: MemoryAccount)(body: ResultRows => A): A =
    val rows = new ResultRows(memory)
    try body(rows)
    finally
      val _ = memory.release(rows.reserved)

  /** A row, its vector, and the array of the vector. */
  private def rowBytes(width: Int): Long =
    40L + HeapArrays.bytes(width, HeapArrays.Reference)

  /** The object of one value. A null has none. The text of a string is counted by dictionary. */
  private def cellBytes(kind: ColumnKind): Long = kind match
    case ColumnKind.Int32 | ColumnKind.Float32 | ColumnKind.Bool | ColumnKind.Date |
        ColumnKind.Utf8 =>
      16L
    case ColumnKind.Int64 | ColumnKind.Float64 | ColumnKind.Timestamp | ColumnKind.Time => 24L
    case ColumnKind.Decimal(_, _) | ColumnKind.Uuid => 32L
    // The bytes, with an object and an array around them.
    case ColumnKind.Binary => 16L + HeapArrays.Object + 16L

package com.ewoodbury.scarlet.execution

import java.util.IdentityHashMap

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * Turns column batches into rows and reserves what the rows take, a batch at a time, before they
 * are made. A row is several objects for each value, so the rows of a result often take more than
 * all of the query before them. They are given back when the caller gets them.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.Null"))
private[execution] final class ResultRows private (memory: MemoryAccount):
  // How many strings of each dictionary are counted, for those that keep them.
  private val texts = new IdentityHashMap[Texts, Int]
  // Each large dictionary of a batch, and from its second batch on the copy that keeps strings.
  private val large = new IdentityHashMap[Texts, Texts]
  private var bytes = 0L
  private var reserved = 0L

  def of(fields: Vector[ColumnField], batch: ColumnBatch): Vector[Row] =
    if fields.isEmpty || batch.length == 0 then Vector.empty[Row]
    else
      val columns = batch.columns.map(kept)
      grow(
        batch.length * ResultRows.rowBytes(fields.size) +
          fields
            .lazyZip(columns)
            .map((field, column) => cells(field, column, batch.length, shared = true))
            .sum,
      )
      WideBatch.decode(new ColumnBatch(batch.schema, columns, batch.length), fields)

  /**
   * The column, over a dictionary that keeps its strings if an earlier batch had the same one. All
   * batches of a join can name the texts of one side, and the rows then share the strings.
   */
  private def kept(column: Column): Column = column match
    case c: DictUtf8Column =>
      val own = kept(c.texts)
      if own eq c.texts then c else DictUtf8Column.of(own, c.codes, c.validity, c.length)
    case c: NestedColumn =>
      val children = c.children.map(kept)
      if children.corresponds(c.children)(_ eq _) then c
      else
        c.kind match
          case kind: ColumnKind.Struct =>
            NestedColumn.struct(kind, children, c.validity, c.length)
          case kind: (ColumnKind.List | ColumnKind.Map) =>
            NestedColumn.repeated(kind, c.offsets, children, c.validity, c.length)
    case other => other

  private def kept(found: Texts): Texts =
    if found.keeps then found
    else
      val known = large.get(found)
      val own = if known eq null then found else if known eq found then found.keeping else known
      if !(own eq known) then
        val _ = large.put(found, own)
      own

  /** The rows of a decoded scan batch, which needs no encoding first. */
  @SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.SeqApply"))
  def of(table: WideColumns): Vector[Row] =
    val read = table.read
    var more = table.length * ResultRows.rowBytes(table.fields.size)
    var at = 0
    while at < read.length do
      read(at) match
        case Some(column) => more += cells(column)
        case None =>
      at += 1
    grow(more)
    table.rows

  /** A small result is not worth the count. */
  private def grow(more: Long): Unit =
    bytes += more
    if bytes > ResultRows.Uncounted then
      val _ = memory.reserve(bytes - reserved)
      reserved = bytes

  /** `shared` says that rows with one code get one cell, when the dictionary is not longer. */
  private def cells(field: ColumnField, column: Column, rows: Int, shared: Boolean): Long =
    val present = Validity.countSet(column.validity.words, rows).toLong
    val behind = column match
      case c: DictUtf8Column =>
        val once = shared && c.texts.length <= rows
        strings(c.texts, if once then math.min(present, c.texts.length.toLong) else present)
      case c: NestedColumn => nested(c)
      case _ => 0L
    present * ResultRows.cellBytes(field.kind) + behind

  private def cells(column: WideColumn): Long =
    val present = ResultRows.presentCount(column).toLong
    val behind = column match
      case c: WideUtf8 => c.coded.fold(0L)(view => strings(view.texts, present))
      case c: WideNested =>
        c.children.map(child => cells(child) + ResultRows.held(child.length)).sum
      case _ => 0L
    present * ResultRows.cellBytes(column.field.kind) + behind

  /** The values in structs, lists and maps, and the arrays that hold them. */
  private def nested(column: NestedColumn): Long =
    val kinds = column.kind match
      case ColumnKind.Struct(fields) => fields.map(_.kind)
      case ColumnKind.List(element) => Vector(element)
      case ColumnKind.Map(key, value) => Vector(key, value)
    kinds
      .lazyZip(column.children)
      .map { (kind, child) =>
        cells(ColumnField("element", kind), child, child.length, shared = false) +
          ResultRows.held(child.length)
      }
      .sum

  /**
   * The strings that `reads` cells make. An entry of a dictionary that keeps its strings becomes
   * one string for all batches, and of another one a string for each read.
   */
  private def strings(found: Texts, reads: Long): Long =
    if !found.keeps then found.made(reads)
    else
      val counted = texts.getOrDefault(found, 0)
      val more = math.min(reads, (found.length - counted).toLong).toInt
      if more == 0 then 0L
      else
        val _ = texts.put(found, counted + more)
        found.unmade(more)

@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[execution] object ResultRows:

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def countPresent(length: Int, fully: Boolean, present: Array[Boolean]): Int =
    if fully then length
    else
      var found = 0
      var row = 0
      while row < length do
        if present(row) then found += 1
        row += 1
      found

  private def presentCount(column: WideColumn): Int = column match
    case c: WideInt32 => countPresent(c.length, c.fullyPresent, c.present)
    case c: WideInt64 => countPresent(c.length, c.fullyPresent, c.present)
    case c: WideFloat64 => countPresent(c.length, c.fullyPresent, c.present)
    case c: WideFloat32 => countPresent(c.length, c.fullyPresent, c.present)
    case c: WideBool => countPresent(c.length, c.fullyPresent, c.present)
    case c: WideUtf8 => countPresent(c.length, c.fullyPresent, c.present)
    case c: WideDate => countPresent(c.length, c.fullyPresent, c.present)
    case c: WideTimestamp => countPresent(c.length, c.fullyPresent, c.present)
    case c: WideTime => countPresent(c.length, c.fullyPresent, c.present)
    case c: WideBinary => countPresent(c.length, c.fullyPresent, c.present)
    case c: WideUuid => countPresent(c.length, c.fullyPresent, c.present)
    case c: WideNested => countPresent(c.length, c.fullyPresent, c.present)

  private val Uncounted = 64L << 10

  def scoped[A](memory: MemoryAccount)(body: ResultRows => A): A =
    val rows = new ResultRows(memory)
    try body(rows)
    finally
      val _ = memory.release(rows.reserved)

  /** A row, its vector, and the array of the vector. */
  private def rowBytes(width: Int): Long =
    40L + HeapArrays.bytes(width, HeapArrays.Reference)

  /** The places of `values` in vectors, and the pairs of a map. */
  private def held(values: Int): Long = values.toLong * (HeapArrays.Reference + 12L)

  /** The object of one value. A null has none. The text of a string is counted by dictionary. */
  private def cellBytes(kind: ColumnKind): Long = kind match
    case ColumnKind.Unsupported(reason) => UnsupportedColumn.refuse(reason)
    // The value, with a row or a vector and an array in it.
    case _: ColumnKind.Nested => 16L + HeapArrays.Object + 40L + 16L
    case ColumnKind.Int32 | ColumnKind.Float32 | ColumnKind.Bool | ColumnKind.Date |
        ColumnKind.Utf8 =>
      16L
    case ColumnKind.Int64 | ColumnKind.Float64 | ColumnKind.Timestamp | ColumnKind.Time => 24L
    case ColumnKind.Decimal(_, _) | ColumnKind.Uuid => 32L
    // The bytes, with an object and an array around them.
    case ColumnKind.Binary => 16L + HeapArrays.Object + 16L

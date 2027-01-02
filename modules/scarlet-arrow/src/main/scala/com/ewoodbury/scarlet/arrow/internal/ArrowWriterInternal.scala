package com.ewoodbury.scarlet.arrow.internal

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}

import com.ewoodbury.scarlet.core.internal.*
import com.ewoodbury.scarlet.core.{BinaryBytes, ColumnField, ColumnKind}

/** One encoded column: its buffers in body order and its null count. */
private[arrow] final case class EncodedColumn(buffers: Vector[Array[Byte]], nullCount: Long)

/** A dictionary plan for one UTF-8 column: the entry strings, in code order. */
private[arrow] final case class DictionaryPlan(entries: Array[String])

/**
 * Writes Arrow IPC streams and files (Feather v2) from `WideInput` batches, in pure JVM code. The
 * writer covers every type the 1634 reader reads: primitives, validity, UTF-8 (plain or
 * dictionary-encoded when every batch shares a dictionary smaller than the column), binary, UUID
 * as fixed binary 16, dates, timestamps and times as microseconds, and decimals up to 18 digits.
 * Nested kinds and decimals over 18 digits are refused by name.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.MutableDataStructures",
    "org.wartremover.warts.Var",
    "org.wartremover.warts.Array",
    "org.wartremover.warts.SeqApply",
  ),
)
private[arrow] object ArrowWriterInternal:

  private val Magic = Array[Byte](0x41, 0x52, 0x52, 0x4f, 0x57, 0x31, 0x00, 0x00)

  /** Writes an IPC stream: magic, schema, dictionary batches, then one record batch per input. */
  def writeStream(
      path: Path,
      schema: Vector[ColumnField],
      batches: Vector[Vector[WideInput]],
  ): Unit =
    val _ = Files.write(path, assemble(schema, batches, file = false))

  /** Writes an IPC file (Feather v2): stream messages, then a footer with block offsets. */
  def writeFile(
      path: Path,
      schema: Vector[ColumnField],
      batches: Vector[Vector[WideInput]],
  ): Unit =
    val _ = Files.write(path, assemble(schema, batches, file = true))

  private def assemble(
      schema: Vector[ColumnField],
      batches: Vector[Vector[WideInput]],
      file: Boolean,
  ): Array[Byte] =
    val plans = dictionaryPlans(schema, batches)
    val out = scala.collection.mutable.ArrayBuffer.empty[Byte]
    val blocks = scala.collection.mutable.ArrayBuffer.empty[ArrowMessagesInternal.Block]
    out ++= Magic
    out ++= frame(ArrowMessagesInternal.schemaMessage(schema, plans))
    plans.zipWithIndex.foreach { case (plan, index) =>
      plan.foreach { dictionary =>
        val framed = ArrowMessagesInternal.dictionaryMessage(index.toLong, dictionary.entries)
        blocks += ArrowMessagesInternal.blockAt(out.size, framed)
        out ++= frame(framed)
      }
    }
    batches.foreach { batch =>
      val framed = ArrowMessagesInternal.recordBatchMessage(encodeBatch(batch, plans))
      blocks += ArrowMessagesInternal.blockAt(out.size, framed)
      out ++= frame(framed)
    }
    if file then out ++= ArrowMessagesInternal.footer(schema, blocks.toVector)
    out.toArray

  /**
   * A dictionary plan per column, when every batch carries a coded UTF-8 column with the same
   * dictionary and it is smaller than the column it replaces. Otherwise the column is plain.
   */
  private def dictionaryPlans(
      schema: Vector[ColumnField],
      batches: Vector[Vector[WideInput]],
  ): Vector[Option[DictionaryPlan]] =
    schema.indices.map { index =>
      val coded: Vector[Option[Utf8Codes]] = batches.map { batch =>
        batch
          .lift(index)
          .map(_.toColumn)
          .flatMap { case c: WideUtf8 => c.coded; case _ => None }
      }
      if coded.exists(_.isEmpty) then None
      else
        val entries = coded.flatten.headOption.map(_.texts.all)
        val totalRows = batches.map(_.length).sum
        entries.flatMap { first =>
          if coded.flatten.forall(_.texts.all.sameElements(first)) && first.length < totalRows
          then Some(DictionaryPlan(first))
          else None
        }
    }.toVector

  private def encodeBatch(
      batch: Vector[WideInput],
      plans: Vector[Option[DictionaryPlan]],
  ): ArrowMessagesInternal.BuiltBatch =
    val columns = batch.map(_.toColumn)
    val rows = columns.headOption.map(_.length).getOrElse(0)
    val encoded = columns.zipWithIndex.map { case (column, index) =>
      encodeColumn(column, plans.lift(index).flatten)
    }
    ArrowMessagesInternal.BuiltBatch(
      rows,
      encoded.flatMap(_.buffers),
      encoded.map(_.nullCount),
    )

  private def encodeColumn(
      column: WideColumn,
      dictionary: Option[DictionaryPlan],
  ): EncodedColumn =
    column match
      case c: WideInt32 =>
        EncodedColumn(Vector(validity(c.present), ints(c.values)), nullCount(c.present))
      case c: WideInt64 =>
        c.field.kind match
          case ColumnKind.Decimal(precision, scale) =>
            if precision > 18 then
              throw new ArrowRefused(
                s"Decimal($precision,$scale) for column ${c.field.name} is not supported: precision over 18",
              )
            EncodedColumn(Vector(validity(c.present), decimal128(c.values)), nullCount(c.present))
          case _ =>
            EncodedColumn(Vector(validity(c.present), longs(c.values)), nullCount(c.present))
      case c: WideInt128 =>
        throw new ArrowRefused(
          s"Decimal(${c.field.kind.label}) for column ${c.field.name} is not supported: precision over 18",
        )
      case c: WideFloat64 =>
        EncodedColumn(Vector(validity(c.present), doubles(c.values)), nullCount(c.present))
      case c: WideFloat32 =>
        EncodedColumn(Vector(validity(c.present), floats(c.values)), nullCount(c.present))
      case c: WideBool =>
        EncodedColumn(Vector(validity(c.present), bits(c.values)), nullCount(c.present))
      case c: WideUtf8 =>
        if dictionary.isDefined && c.coded.isDefined then
          EncodedColumn(Vector(validity(c.present), ints(c.coded.get.codes)), nullCount(c.present))
        else
          val strings = c.values
          EncodedColumn(
            Vector(validity(c.present), offsets(strings), dataBytes(strings)),
            nullCount(c.present),
          )
      case c: WideDate =>
        EncodedColumn(Vector(validity(c.present), ints(c.values)), nullCount(c.present))
      case c: WideTimestamp =>
        EncodedColumn(Vector(validity(c.present), longs(c.values)), nullCount(c.present))
      case c: WideTime =>
        EncodedColumn(Vector(validity(c.present), longs(c.values)), nullCount(c.present))
      case c: WideBinary =>
        val values = c.values
        EncodedColumn(
          Vector(validity(c.present), offsets(values), dataBytes(values)),
          nullCount(c.present),
        )
      case c: WideUuid =>
        EncodedColumn(
          Vector(validity(c.present), uuidBytes(c.msbs, c.lssbs)),
          nullCount(c.present),
        )
      case other =>
        throw new ArrowRefused(
          s"column kind ${other.field.kind.label} for column ${other.field.name} is not supported",
        )

  private def nullCount(present: Array[Boolean]): Long = present.count(b => !b).toLong

  private def validity(present: Array[Boolean]): Array[Byte] =
    val out = new Array[Byte]((present.length + 7) / 8)
    var row = 0
    while row < present.length do
      if present(row) then out(row >>> 3) = (out(row >>> 3) | (1 << (row & 7))).toByte
      row += 1
    out

  private def ints(values: Array[Int]): Array[Byte] =
    val out = new Array[Byte](values.length * 4)
    var row = 0
    while row < values.length do
      System.arraycopy(FlatBufferBuilder.int32(values(row)), 0, out, row * 4, 4)
      row += 1
    out

  private def longs(values: Array[Long]): Array[Byte] =
    val out = new Array[Byte](values.length * 8)
    var row = 0
    while row < values.length do
      System.arraycopy(FlatBufferBuilder.int64(values(row)), 0, out, row * 8, 8)
      row += 1
    out

  private def floats(values: Array[Float]): Array[Byte] =
    ints(values.map(java.lang.Float.floatToIntBits))

  private def doubles(values: Array[Double]): Array[Byte] =
    longs(values.map(java.lang.Double.doubleToLongBits))

  private def bits(values: Array[Boolean]): Array[Byte] =
    val out = new Array[Byte]((values.length + 7) / 8)
    var row = 0
    while row < values.length do
      if values(row) then out(row >>> 3) = (out(row >>> 3) | (1 << (row & 7))).toByte
      row += 1
    out

  private def decimal128(values: Array[Long]): Array[Byte] =
    val out = new Array[Byte](values.length * 16)
    var row = 0
    while row < values.length do
      System.arraycopy(FlatBufferBuilder.int64(values(row)), 0, out, row * 16, 8)
      System.arraycopy(
        FlatBufferBuilder.int64(if values(row) < 0 then -1L else 0L),
        0,
        out,
        row * 16 + 8,
        8,
      )
      row += 1
    out

  private def uuidBytes(msbs: Array[Long], lssbs: Array[Long]): Array[Byte] =
    val out = new Array[Byte](msbs.length * 16)
    var row = 0
    while row < msbs.length do
      System.arraycopy(FlatBufferBuilder.int64(msbs(row)), 0, out, row * 16, 8)
      System.arraycopy(FlatBufferBuilder.int64(lssbs(row)), 0, out, row * 16 + 8, 8)
      row += 1
    out

  private def offsets(values: Array[String]): Array[Byte] =
    ints(cumulative(values.map(_.getBytes(StandardCharsets.UTF_8).length)))

  private def dataBytes(values: Array[String]): Array[Byte] =
    values.flatMap(_.getBytes(StandardCharsets.UTF_8))

  private def offsets(values: Array[BinaryBytes]): Array[Byte] =
    ints(cumulative(values.map(_.length)))

  private def dataBytes(values: Array[BinaryBytes]): Array[Byte] =
    values.flatMap(_.toArray)

  private def cumulative(lengths: Array[Int]): Array[Int] =
    val out = new Array[Int](lengths.length + 1)
    var at = 0
    var row = 0
    while row < lengths.length do
      out(row) = at
      at += lengths(row)
      row += 1
    out(lengths.length) = at
    out

  private def frame(message: ArrowMessagesInternal.Framed): Array[Byte] =
    FlatBufferBuilder.int32(-1) ++
      FlatBufferBuilder.int32(message.meta.length) ++
      message.meta ++
      Array.fill(pad8(message.meta.length))(0.toByte) ++
      message.body ++
      Array.fill(pad8(message.body.length))(0.toByte)

  private def pad8(amount: Int): Int = (8 - (amount % 8)) % 8

package com.ewoodbury.scarlet.arrow.internal

import java.nio.charset.StandardCharsets

import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

/**
 * Builds the FlatBuffers metadata of Arrow IPC messages and the file footer. A `Framed` message
 * carries its metadata bytes and body bytes; the caller frames them with the continuation marker
 * and 8-byte padding.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.MutableDataStructures",
    "org.wartremover.warts.Var",
    "org.wartremover.warts.Array",
    "org.wartremover.warts.SeqApply",
  ),
)
private[arrow] object ArrowMessagesInternal:

  private val Magic = Array[Byte](0x41, 0x52, 0x52, 0x4f, 0x57, 0x31, 0x00, 0x00)
  private val Version = 5

  /** One message without framing: metadata FlatBuffer and body bytes. */
  final case class Framed(meta: Array[Byte], body: Array[Byte])

  /** One batch encoded as buffer bytes, in body order, with a null count per column. */
  final case class BuiltBatch(rows: Int, buffers: Vector[Array[Byte]], nullCounts: Vector[Long])

  /** A footer block: where one batch message sits in the file. */
  final case class Block(offset: Long, metaLength: Int, bodyLength: Int, bodyOffset: Long)

  def blockAt(position: Int, framed: Framed): Block =
    Block(
      position.toLong,
      framed.meta.length,
      framed.body.length,
      (position + 8 + framed.meta.length + pad8(framed.meta.length)).toLong,
    )

  /** The Schema message for `schema`, with dictionary encodings from `plans`. */
  def schemaMessage(schema: Vector[ColumnField], plans: Vector[Option[DictionaryPlan]]): Framed =
    val schemaTable = new FlatBufferBuilder
    schemaTable.ref(
      0,
      FlatBufferBuilder.vectorOfTables(
        schema.zipWithIndex.map { case (field, index) =>
          fieldTable(field, plans.lift(index).flatten, index.toLong)
        },
      ),
    )
    schemaTable.i32(1, Version)
    val (meta, body) = messageMeta(1, schemaTable.finish(), body = Array.empty[Byte])
    Framed(meta, body)

  /** A DictionaryBatch carrying one UTF-8 dictionary, valid over its entries. */
  def dictionaryMessage(id: Long, entries: Array[String]): Framed =
    val encoded = encodeDictionary(entries)
    val batch = recordBatchTable(encoded.rows, encoded.buffers, encoded.nullCounts)
    val header = new FlatBufferBuilder
    header.i64(0, id)
    header.tableRef(1, batch)
    header.bool(2, false)
    val (meta, body) = messageMeta(2, header.finish(), encoded.body)
    Framed(meta, body)

  /** A RecordBatch message over already-encoded column buffers. */
  def recordBatchMessage(batch: BuiltBatch): Framed =
    val table = recordBatchTable(batch.rows, batch.buffers, batch.nullCounts)
    val (meta, body) = messageMeta(3, table, bodyBytes(batch.buffers))
    Framed(meta, body)

  private def messageMeta(
      headerType: Int,
      header: Array[Byte],
      body: Array[Byte],
  ): (Array[Byte], Array[Byte]) =
    val message = new FlatBufferBuilder
    message.u8(0, headerType)
    message.tableRef(1, header)
    message.i32(2, Version)
    message.i64(4, body.length.toLong)
    (message.finishRoot(), body)

  /** The file footer: version, schema, and the blocks of every batch message. */
  def footer(schema: Vector[ColumnField], blocks: Vector[Block]): Array[Byte] =
    val schemaTable = new FlatBufferBuilder
    schemaTable.ref(
      0,
      FlatBufferBuilder.vectorOfTables(
        schema.map(field => fieldTable(field, None)),
      ),
    )
    schemaTable.i32(1, Version)
    val blockTables = blocks.map { block =>
      val b = new FlatBufferBuilder
      b.i64(0, block.offset)
      b.i32(1, block.metaLength)
      b.i32(2, block.bodyLength)
      b.i64(3, block.bodyOffset)
      b.finish()
    }
    val footer = new FlatBufferBuilder
    footer.i32(0, Version)
    footer.tableRef(1, schemaTable.finish())
    footer.ref(3, FlatBufferBuilder.vectorOfTables(blockTables))
    val bytes = footer.finishRoot()
    bytes ++ FlatBufferBuilder.int32(bytes.length) ++ Magic

  private def fieldTable(
      field: ColumnField,
      dictionary: Option[DictionaryPlan],
      id: Long = 0L,
  ): Array[Byte] =
    val table = new FlatBufferBuilder
    table.str(0, field.name)
    table.bool(1, true)
    val (tag, typeTable) = typeTableOf(field.kind)
    table.u8(2, tag)
    table.tableRef(3, typeTable)
    dictionary.foreach { _ =>
      val dict = new FlatBufferBuilder
      dict.i64(0, id)
      dict.tableRef(1, intTypeTable(32, true))
      dict.bool(2, false)
      table.tableRef(6, dict.finish())
    }
    table.finish()

  private def typeTableOf(kind: ColumnKind): (Int, Array[Byte]) =
    kind match
      case ColumnKind.Int32 => (2, intTypeTable(32, true))
      case ColumnKind.Int64 => (2, intTypeTable(64, true))
      case ColumnKind.Float32 => (3, floatTypeTable(1))
      case ColumnKind.Float64 => (3, floatTypeTable(2))
      case ColumnKind.Bool => (24, emptyTable())
      case ColumnKind.Utf8 => (5, emptyTable())
      case ColumnKind.Binary => (4, emptyTable())
      case ColumnKind.Date => (8, dateTypeTable())
      case ColumnKind.Timestamp => (10, timestampTypeTable())
      case ColumnKind.Time => (9, timeTypeTable())
      case ColumnKind.Uuid => (6, fixedBinaryTypeTable(16))
      case ColumnKind.Decimal(precision, scale) => (7, decimalTypeTable(precision, scale))
      case other =>
        throw new ArrowRefused(s"column kind ${other.label} is not supported by the Arrow writer")

  private def intTypeTable(bitWidth: Int, signed: Boolean): Array[Byte] =
    val t = new FlatBufferBuilder
    t.i32(0, bitWidth)
    t.bool(1, signed)
    t.finish()

  private def floatTypeTable(precision: Int): Array[Byte] =
    val t = new FlatBufferBuilder
    t.u8(0, precision)
    t.finish()

  private def dateTypeTable(): Array[Byte] =
    val t = new FlatBufferBuilder
    t.u8(0, 0)
    t.finish()

  private def timestampTypeTable(): Array[Byte] =
    val t = new FlatBufferBuilder
    t.u8(0, 2)
    t.finish()

  private def timeTypeTable(): Array[Byte] =
    val t = new FlatBufferBuilder
    t.u8(0, 2)
    t.i32(1, 64)
    t.finish()

  private def fixedBinaryTypeTable(byteWidth: Int): Array[Byte] =
    val t = new FlatBufferBuilder
    t.i32(0, byteWidth)
    t.finish()

  private def decimalTypeTable(precision: Int, scale: Int): Array[Byte] =
    val t = new FlatBufferBuilder
    t.i32(0, precision)
    t.i32(1, scale)
    t.i32(2, 128)
    t.finish()

  private def emptyTable(): Array[Byte] = new FlatBufferBuilder().finish()

  /** A RecordBatch FlatBuffer over buffer byte arrays; offsets are cumulative over the body. */
  private def recordBatchTable(
      rows: Int,
      buffers: Vector[Array[Byte]],
      nullCounts: Vector[Long],
  ): Array[Byte] =
    val nodes = nullCounts.map { count =>
      val node = new FlatBufferBuilder
      node.i32(0, rows)
      node.i64(1, count)
      node.finish()
    }
    var at = 0
    val bufferTables = buffers.map { bytes =>
      val b = new FlatBufferBuilder
      b.i64(0, at.toLong)
      b.i32(1, bytes.length)
      b.i32(2, 0)
      b.i64(3, 0L)
      at += bytes.length
      b.finish()
    }
    val table = new FlatBufferBuilder
    table.i32(0, rows)
    table.ref(1, FlatBufferBuilder.vectorOfTables(nodes))
    table.ref(2, FlatBufferBuilder.vectorOfTables(bufferTables))
    table.finish()

  private def encodeDictionary(entries: Array[String]): DictionaryBatch =
    val present = Array.fill(entries.length)(true)
    val validity = validityBytes(present)
    val offsets = cumulativeOffsets(entries)
    val bytes = entries.flatMap(_.getBytes(StandardCharsets.UTF_8))
    DictionaryBatch(
      rows = entries.length,
      buffers = Vector(validity, ints(offsets), bytes),
      nullCounts = Vector(0L),
      body = validity ++ ints(offsets) ++ bytes,
    )

  private final case class DictionaryBatch(
      rows: Int,
      buffers: Vector[Array[Byte]],
      nullCounts: Vector[Long],
      body: Array[Byte],
  )

  private def bodyBytes(buffers: Vector[Array[Byte]]): Array[Byte] =
    buffers.foldLeft(Array.empty[Byte])(_ ++ _)

  private def validityBytes(present: Array[Boolean]): Array[Byte] =
    val out = new Array[Byte]((present.length + 7) / 8)
    var row = 0
    while row < present.length do
      if present(row) then out(row >>> 3) = (out(row >>> 3) | (1 << (row & 7))).toByte
      row += 1
    out

  private def cumulativeOffsets(values: Array[String]): Array[Int] =
    val out = new Array[Int](values.length + 1)
    var at = 0
    var row = 0
    while row < values.length do
      out(row) = at
      at += values(row).getBytes(StandardCharsets.UTF_8).length
      row += 1
    out(values.length) = at
    out

  private def ints(values: Array[Int]): Array[Byte] =
    val out = new Array[Byte](values.length * 4)
    var row = 0
    while row < values.length do
      System.arraycopy(FlatBufferBuilder.int32(values(row)), 0, out, row * 4, 4)
      row += 1
    out

  private def pad8(amount: Int): Int = (8 - (amount % 8)) % 8

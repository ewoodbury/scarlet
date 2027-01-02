package com.ewoodbury.scarlet.arrow

import java.nio.charset.StandardCharsets

/**
 * Test-only Arrow IPC encoder: builds FlatBuffers forward, one table at a time, with vtables
 * placed before their tables. Writes stream-format files (magic plus messages, no footer) for the
 * scalar types the reader covers. Independent of the reader's decoder on purpose.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.MutableDataStructures",
    "org.wartremover.warts.Var",
    "org.wartremover.warts.Array",
    "org.wartremover.warts.SeqApply",
  ),
)
object ArrowTestWriter:

  private def int32(v: Int): Array[Byte] =
    Array(v.toByte, (v >>> 8).toByte, (v >>> 16).toByte, (v >>> 24).toByte)
  private def int64(v: Long): Array[Byte] =
    Array.tabulate(8)(i => ((v >>> (i * 8)) & 0xff).toByte)
  private def byteOf(v: Int): Array[Byte] = Array(v.toByte)
  private def shortOf(v: Int): Array[Byte] = Array(v.toByte, (v >>> 8).toByte)

  /** A FlatBuffer table: scalars inline, refs appended after the table. */
  private final class TableBuilder:
    private val scalars = scala.collection.mutable.Map.empty[Int, Array[Byte]]
    private val refs = scala.collection.mutable.Map.empty[Int, Array[Byte]]
    private val tableRefs = scala.collection.mutable.Set.empty[Int]

    def scalar(field: Int, bytes: Array[Byte]): TableBuilder =
      scalars(field) = bytes
      this
    def ref(field: Int, bytes: Array[Byte]): TableBuilder =
      refs(field) = bytes
      this

    /** A reference to a nested table: its uoffset points at the table's soffset. */
    def tableRef(field: Int, bytes: Array[Byte]): TableBuilder =
      refs(field) = bytes
      tableRefs += field
      this
    def str(field: Int, value: String): TableBuilder =
      val bytes = value.getBytes(StandardCharsets.UTF_8)
      ref(field, int32(bytes.length) ++ bytes ++ Array(0.toByte))
    def bool(field: Int, value: Boolean): TableBuilder =
      scalar(field, byteOf(if value then 1 else 0))
    def u8(field: Int, value: Int): TableBuilder = scalar(field, byteOf(value))
    def i32(field: Int, value: Int): TableBuilder = scalar(field, int32(value))
    def i64(field: Int, value: Long): TableBuilder = scalar(field, int64(value))

    /** The table bytes without a root prefix: vtable, then the table itself. */
    def finish(): Array[Byte] = build()._1

    /** The table as a standalone FlatBuffer, with its root uoffset. */
    def finishRoot(): Array[Byte] =
      val (body, vtableSize) = build()
      int32(4 + vtableSize) ++ body

    private def build(): (Array[Byte], Int) =
      val fields = (scalars.keySet ++ refs.keySet).toVector.sorted
      val maxId = fields.lastOption.getOrElse(-1)
      val sizes = fields.map(f => if scalars.contains(f) then scalars(f).length else 4)
      val tableSize = 4 + sizes.sum
      val vtableSize = 4 + (maxId + 1) * 2
      val out = scala.collection.mutable.ArrayBuffer.empty[Byte]
      // Vtable: size, table size, then one entry per field id, 0 when absent.
      out ++= shortOf(vtableSize)
      out ++= shortOf(tableSize)
      var at = 4
      (0 to maxId).foreach { f =>
        if scalars.contains(f) || refs.contains(f) then
          out ++= shortOf(at)
          at += (if scalars.contains(f) then scalars(f).length else 4)
        else out ++= shortOf(0)
      }
      out ++= int32(vtableSize) // soffset: distance from vtable to table start
      val fieldPos = scala.collection.mutable.Map.empty[Int, Int]
      fields.foreach { f =>
        fieldPos(f) = out.size
        if scalars.contains(f) then out ++= scalars(f)
        else out ++= int32(0) // patched below
      }
      fields.foreach { f =>
        if refs.contains(f) then
          val refStart = out.size
          out ++= refs(f)
          val lead = if tableRefs.contains(f) then vtableSizeOf(refs(f)) else 0
          val patch = refStart + lead - fieldPos(f)
          val at = fieldPos(f)
          out(at) = patch.toByte
          out(at + 1) = (patch >>> 8).toByte
          out(at + 2) = (patch >>> 16).toByte
          out(at + 3) = (patch >>> 24).toByte
      }
      (out.toArray, vtableSize)

  private def vtableSizeOf(bytes: Array[Byte]): Int =
    (bytes(0) & 0xff) | ((bytes(1) & 0xff) << 8)

  private def vectorOfTables(tables: Vector[Array[Byte]]): Array[Byte] =
    val out = scala.collection.mutable.ArrayBuffer.empty[Byte]
    out ++= int32(tables.size)
    val positions = scala.collection.mutable.ArrayBuffer.empty[Int]
    tables.foreach { _ =>
      positions += out.size
      out ++= int32(0)
    }
    var offset = out.size
    tables.zipWithIndex.foreach { case (table, index) =>
      val start = offset
      out ++= table
      offset += table.length
      val pos = positions(index)
      val patch = start + vtableSizeOf(table) - pos
      out(pos) = patch.toByte
      out(pos + 1) = (patch >>> 8).toByte
      out(pos + 2) = (patch >>> 16).toByte
      out(pos + 3) = (patch >>> 24).toByte
    }
    out.toArray

  // Type tables.
  def intType(bitWidth: Int, signed: Boolean): Array[Byte] =
    new TableBuilder().i32(0, bitWidth).bool(1, signed).finish()
  def floatType(precision: Int): Array[Byte] = new TableBuilder().u8(0, precision).finish()
  def dateType(unit: Int): Array[Byte] = new TableBuilder().u8(0, unit).finish()
  def timeType(unit: Int, bitWidth: Int): Array[Byte] =
    new TableBuilder().u8(0, unit).i32(1, bitWidth).finish()
  def timestampType(unit: Int): Array[Byte] = new TableBuilder().u8(0, unit).finish()
  def decimalType(precision: Int, scale: Int): Array[Byte] =
    new TableBuilder().i32(0, precision).i32(1, scale).i32(2, 128).finish()
  def fixedType(byteWidth: Int): Array[Byte] = new TableBuilder().i32(0, byteWidth).finish()
  def emptyType(): Array[Byte] = new TableBuilder().finish()
  def boolType(): Array[Byte] = new TableBuilder().finish()

  def field(name: String, nullable: Boolean, typeTag: Int, typ: Array[Byte]): Array[Byte] =
    new TableBuilder().str(0, name).bool(1, nullable).u8(2, typeTag).tableRef(3, typ).finish()

  def fieldWithDictionary(
      name: String,
      nullable: Boolean,
      typeTag: Int,
      typ: Array[Byte],
      dictId: Long,
      indexBitWidth: Int,
  ): Array[Byte] =
    val dict = new TableBuilder().i64(0, dictId).tableRef(1, intType(indexBitWidth, true)).finish()
    new TableBuilder()
      .str(0, name)
      .bool(1, nullable)
      .u8(2, typeTag)
      .tableRef(3, typ)
      .tableRef(6, dict)
      .finish()

  def schema(fields: Vector[Array[Byte]]): Array[Byte] =
    new TableBuilder().ref(0, vectorOfTables(fields)).finish()

  private def fieldNode(length: Int, nullCount: Long): Array[Byte] =
    new TableBuilder().i32(0, length).i64(1, nullCount).finish()

  private def buffer(offset: Long, length: Int, byteWidth: Int, count: Long): Array[Byte] =
    new TableBuilder().i64(0, offset).i32(1, length).i32(2, byteWidth).i64(3, count).finish()

  private def recordBatch(
      length: Int,
      nodes: Vector[Array[Byte]],
      buffers: Vector[Array[Byte]],
  ): Array[Byte] =
    new TableBuilder()
      .i32(0, length)
      .ref(1, vectorOfTables(nodes))
      .ref(2, vectorOfTables(buffers))
      .finish()

  private def message(headerType: Int, header: Array[Byte], bodyLength: Long): Array[Byte] =
    new TableBuilder()
      .u8(0, headerType)
      .tableRef(1, header)
      .u8(2, 0)
      .i32(3, header.length)
      .i64(4, bodyLength)
      .finishRoot()

  private def frame(meta: Array[Byte], body: Array[Byte]): Array[Byte] =
    val out = scala.collection.mutable.ArrayBuffer.empty[Byte]
    out ++= int32(-1)
    out ++= int32(meta.length)
    out ++= meta
    while (out.size % 8 != 0) out += 0.toByte
    out ++= body
    while (out.size % 8 != 0) out += 0.toByte
    out.toArray

  private val Magic = Array[Byte](0x41, 0x52, 0x52, 0x4f, 0x57, 0x31, 0x00, 0x00)

  /** A validity bitmap for `present` flags. */
  def validity(present: Vector[Boolean]): Array[Byte] =
    Array.tabulate((present.length + 7) / 8) { byteAt =>
      var word = 0
      var bit = 0
      while bit < 8 && byteAt * 8 + bit < present.length do
        if present(byteAt * 8 + bit) then word |= 1 << bit
        bit += 1
      word.toByte
    }

  def ints(values: Vector[Int]): Array[Byte] = values.flatMap(v => int32(v)).toArray
  def longs(values: Vector[Long]): Array[Byte] = values.flatMap(v => int64(v)).toArray
  def floats(values: Vector[Float]): Array[Byte] =
    values.flatMap(v => int32(java.lang.Float.floatToIntBits(v))).toArray
  def doubles(values: Vector[Double]): Array[Byte] =
    values.flatMap(v => int64(java.lang.Double.doubleToLongBits(v))).toArray
  def bools(values: Vector[Boolean]): Array[Byte] =
    Array.tabulate((values.length + 7) / 8) { byteAt =>
      var word = 0
      var bit = 0
      while bit < 8 && byteAt * 8 + bit < values.length do
        if values(byteAt * 8 + bit) then word |= 1 << bit
        bit += 1
      word.toByte
    }
  def offsets(values: Vector[String]): Array[Byte] =
    val builder = scala.collection.mutable.ArrayBuffer.empty[Byte]
    var at = 0
    builder ++= int32(0)
    values.foreach { v =>
      at += v.getBytes(StandardCharsets.UTF_8).length
      builder ++= int32(at)
    }
    builder.toArray
  def offsetBytes(values: Vector[String]): Array[Byte] =
    values.flatMap(_.getBytes(StandardCharsets.UTF_8)).toArray
  def bytesOf(value: String): Array[Byte] = value.getBytes(StandardCharsets.UTF_8)
  def decimals(values: Vector[Long]): Array[Byte] =
    values.flatMap(v => int64(v) ++ int64(if v < 0 then -1L else 0L)).toArray

  /** One leaf: validity (if nullable) then data buffers, each with its byte width. */
  def leaf(
      present: Vector[Boolean],
      nullable: Boolean,
      data: Vector[(Array[Byte], Int)],
  ): (Array[Byte], Vector[(Array[Byte], Int)]) =
    val node = fieldNode(present.length, present.count(b => !b).toLong)
    val all = if nullable then (validity(present), 1) +: data else data
    (node, all)

  /** Assembles leaves into field nodes, buffer descriptors with global offsets, and the body. */
  def assemble(
      leaves: Vector[(Array[Byte], Vector[(Array[Byte], Int)])],
      rows: Int,
  ): (Vector[Array[Byte]], Vector[Array[Byte]], Array[Byte]) =
    val nodes = leaves.map(_._1)
    val buffers = scala.collection.mutable.ArrayBuffer.empty[Array[Byte]]
    val body = scala.collection.mutable.ArrayBuffer.empty[Byte]
    leaves.foreach { case (_, chunks) =>
      chunks.foreach { case (chunk, width) =>
        buffers += buffer(body.size.toLong, chunk.length, width, rows.toLong)
        body ++= chunk
      }
    }
    (nodes, buffers.toVector, body.toArray)

  /** Builds a stream-format file with one record batch; `length` is the row count. */
  def streamFileWithBody(
      fields: Vector[Array[Byte]],
      length: Int,
      leaves: Vector[(Array[Byte], Vector[(Array[Byte], Int)])],
  ): Array[Byte] =
    streamFileWithBatches(fields, Vector((length, leaves)))

  /** Builds a stream-format file with several record batches, in order. */
  def streamFileWithBatches(
      fields: Vector[Array[Byte]],
      batches: Vector[(Int, Vector[(Array[Byte], Vector[(Array[Byte], Int)])])],
  ): Array[Byte] =
    val schemaMeta = message(1, schema(fields), 0L)
    val frames = batches.map { case (length, leaves) =>
      val (nodes, buffers, body) = assemble(leaves, length)
      val batch = recordBatch(length, nodes, buffers)
      frame(message(3, batch, body.length.toLong), body)
    }
    Magic ++ frame(schemaMeta, Array.emptyByteArray) ++ frames
      .reduceLeftOption(_ ++ _)
      .getOrElse(Array.emptyByteArray)

  /** A dictionary batch message for a Utf8 dictionary. */
  def dictionaryMessage(
      id: Long,
      values: Vector[String],
      present: Vector[Boolean],
  ): (Array[Byte], Array[Byte]) =
    val offs = offsets(values)
    val body = validity(present) ++ offs ++ offsetBytes(values)
    val nodes = Vector(fieldNode(values.length, present.count(b => !b).toLong))
    val buffers = Vector(
      buffer(0L, validity(present).length, 1, values.length.toLong),
      buffer(validity(present).length.toLong, offs.length, 4, values.length.toLong),
      buffer(
        (validity(present).length + offs.length).toLong,
        offsetBytes(values).length,
        1,
        values.length.toLong,
      ),
    )
    val batch = recordBatch(values.length, nodes, buffers)
    val header = new TableBuilder().i64(0, id).tableRef(1, batch).bool(2, false).finish()
    (message(2, header, body.length.toLong), body)

  /** A stream file with a dictionary message followed by a record batch. */
  def streamFileWithDictionary(
      fields: Vector[Array[Byte]],
      dictionary: (Array[Byte], Array[Byte]),
      length: Int,
      leaves: Vector[(Array[Byte], Vector[(Array[Byte], Int)])],
  ): Array[Byte] =
    val (nodes, buffers, body) = assemble(leaves, length)
    val schemaMeta = message(1, schema(fields), 0L)
    val batch = recordBatch(length, nodes, buffers)
    val meta = message(3, batch, body.length.toLong)
    Magic ++
      frame(schemaMeta, Array.emptyByteArray) ++
      frame(dictionary._1, dictionary._2) ++
      frame(meta, body)

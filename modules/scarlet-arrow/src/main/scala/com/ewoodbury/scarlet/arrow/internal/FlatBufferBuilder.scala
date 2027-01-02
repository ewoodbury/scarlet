package com.ewoodbury.scarlet.arrow.internal

import java.nio.charset.StandardCharsets

/**
 * Builds FlatBuffers forward, one table at a time, with vtables placed before their tables.
 * Scalars sit inline; references are appended after the table and patched up once the layout is
 * known. Only the outermost table of a message carries the root uoffset prefix.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.MutableDataStructures",
    "org.wartremover.warts.Var",
    "org.wartremover.warts.Array",
    "org.wartremover.warts.SeqApply",
  ),
)
private[arrow] final class FlatBufferBuilder:

  private val scalars = scala.collection.mutable.Map.empty[Int, Array[Byte]]
  private val refs = scala.collection.mutable.Map.empty[Int, Array[Byte]]
  private val tableRefs = scala.collection.mutable.Set.empty[Int]

  def scalar(field: Int, bytes: Array[Byte]): Unit =
    scalars(field) = bytes

  def ref(field: Int, bytes: Array[Byte]): Unit =
    refs(field) = bytes

  /** A reference to a nested table: its uoffset points at the table's soffset. */
  def tableRef(field: Int, bytes: Array[Byte]): Unit =
    refs(field) = bytes
    tableRefs += field

  def str(field: Int, value: String): Unit =
    val bytes = value.getBytes(StandardCharsets.UTF_8)
    ref(field, FlatBufferBuilder.int32(bytes.length) ++ bytes ++ Array(0.toByte))

  def bool(field: Int, value: Boolean): Unit =
    scalar(field, Array(if value then 1 else 0).map(_.toByte))

  def u8(field: Int, value: Int): Unit = scalar(field, Array(value.toByte))
  def i32(field: Int, value: Int): Unit = scalar(field, FlatBufferBuilder.int32(value))
  def i64(field: Int, value: Long): Unit = scalar(field, FlatBufferBuilder.int64(value))

  /** The table bytes without a root prefix: vtable, then the table itself. */
  def finish(): Array[Byte] = build()._1

  /** The table as a standalone FlatBuffer, with its root uoffset. */
  def finishRoot(): Array[Byte] =
    val (body, vtableSize) = build()
    FlatBufferBuilder.int32(4 + vtableSize) ++ body

  private def build(): (Array[Byte], Int) =
    val fields = (scalars.keySet ++ refs.keySet).toVector.sorted
    val maxId = fields.lastOption.getOrElse(-1)
    val sizes = fields.map(f => if scalars.contains(f) then scalars(f).length else 4)
    val tableSize = 4 + sizes.sum
    val vtableSize = 4 + (maxId + 1) * 2
    val out = scala.collection.mutable.ArrayBuffer.empty[Byte]
    // Vtable: size, table size, then one entry per field id, 0 when absent.
    out ++= FlatBufferBuilder.shortOf(vtableSize)
    out ++= FlatBufferBuilder.shortOf(tableSize)
    var at = 4
    (0 to maxId).foreach { f =>
      if scalars.contains(f) || refs.contains(f) then
        out ++= FlatBufferBuilder.shortOf(at)
        at += (if scalars.contains(f) then scalars(f).length else 4)
      else out ++= FlatBufferBuilder.shortOf(0)
    }
    out ++= FlatBufferBuilder.int32(vtableSize) // soffset: distance from vtable to table start
    val fieldPos = scala.collection.mutable.Map.empty[Int, Int]
    fields.foreach { f =>
      fieldPos(f) = out.size
      if scalars.contains(f) then out ++= scalars(f)
      else out ++= FlatBufferBuilder.int32(0) // patched below
    }
    fields.foreach { f =>
      if refs.contains(f) then
        val refStart = out.size
        out ++= refs(f)
        val lead = if tableRefs.contains(f) then FlatBufferBuilder.vtableSizeOf(refs(f)) else 0
        val patch = refStart + lead - fieldPos(f)
        val at = fieldPos(f)
        out(at) = patch.toByte
        out(at + 1) = (patch >>> 8).toByte
        out(at + 2) = (patch >>> 16).toByte
        out(at + 3) = (patch >>> 24).toByte
    }
    (out.toArray, vtableSize)

@SuppressWarnings(
  Array(
    "org.wartremover.warts.MutableDataStructures",
    "org.wartremover.warts.Var",
    "org.wartremover.warts.SeqApply",
  ),
)
private[arrow] object FlatBufferBuilder:

  def int32(v: Int): Array[Byte] =
    Array(v.toByte, (v >>> 8).toByte, (v >>> 16).toByte, (v >>> 24).toByte)

  def int64(v: Long): Array[Byte] =
    Array.tabulate(8)(i => ((v >>> (i * 8)) & 0xff).toByte)

  def shortOf(v: Int): Array[Byte] = Array(v.toByte, (v >>> 8).toByte)

  private[arrow] def vtableSizeOf(bytes: Array[Byte]): Int =
    (bytes(0) & 0xff) | ((bytes(1) & 0xff) << 8)

  /** A vector of tables: length, then one uoffset per element, then the tables. */
  def vectorOfTables(tables: Vector[Array[Byte]]): Array[Byte] =
    val out = scala.collection.mutable.ArrayBuffer.empty[Byte]
    out ++= FlatBufferBuilder.int32(tables.size)
    val positions = scala.collection.mutable.ArrayBuffer.empty[Int]
    tables.foreach { _ =>
      positions += out.size
      out ++= FlatBufferBuilder.int32(0)
    }
    var offset = out.size
    tables.zipWithIndex.foreach { case (table, index) =>
      val start = offset
      out ++= table
      offset += table.length
      val pos = positions(index)
      val patch = start + FlatBufferBuilder.vtableSizeOf(table) - pos
      out(pos) = patch.toByte
      out(pos + 1) = (patch >>> 8).toByte
      out(pos + 2) = (patch >>> 16).toByte
      out(pos + 3) = (patch >>> 24).toByte
    }
    out.toArray

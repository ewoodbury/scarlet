package com.ewoodbury.scarlet.arrow.internal

/** One decoded IPC message header with its body bytes. */
private[arrow] sealed trait ArrowMessage:
  def body: Array[Byte]

private[arrow] final case class SchemaMessage(schema: Vector[ArrowField], body: Array[Byte])
    extends ArrowMessage

private[arrow] final case class DictionaryMessage(
    id: Long,
    batch: RecordBatch,
    delta: Boolean,
    body: Array[Byte],
) extends ArrowMessage

private[arrow] final case class BatchMessage(batch: RecordBatch, body: Array[Byte])
    extends ArrowMessage

/** One `RecordBatch` FlatBuffer: row count, field nodes, and buffer descriptors. */
@SuppressWarnings(Array("org.wartremover.warts.SeqApply"))
private[arrow] final case class RecordBatch(
    length: Int,
    nodes: Vector[FieldNode],
    buffers: Vector[Buffer],
):
  /** The buffer at `index` from the body, or a refusal when the descriptor is bad. */
  def bufferBytes(index: Int, body: Array[Byte]): Array[Byte] =
    if index < 0 || index >= buffers.length then
      throw new ArrowFailure(s"RecordBatch buffer $index out of range (${buffers.length} buffers)")
    val buf = buffers(index)
    if buf.offset < 0 || buf.length < 0 || buf.offset + buf.length > body.length then
      throw new ArrowFailure(
        s"RecordBatch buffer $index offset ${buf.offset} length ${buf.length} exceeds body of ${body.length} bytes",
      )
    java.util.Arrays.copyOfRange(body, buf.offset.toInt, buf.offset.toInt + buf.length)

private[arrow] final case class FieldNode(length: Int, nullCount: Long)

private[arrow] final case class Buffer(offset: Long, length: Int, byteWidth: Int, count: Long)

/**
 * Iterates IPC messages over an in-memory byte array. Stream files run from the initial magic to
 * EOF; file (Feather v2) files stop at the footer, whose length and trailing magic delimit the
 * message region.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.SeqApply"))
private[arrow] object ArrowMessages:
  private val Magic = Array[Byte](0x41, 0x52, 0x52, 0x4f, 0x57, 0x31, 0x00, 0x00)

  def iterate(bytes: Array[Byte]): Iterator[ArrowMessage] =
    if bytes.length < 8 || !isMagic(bytes, 0) then
      throw new ArrowFailure("not an Arrow IPC file: missing ARROW1 magic")
    val end = footerEnd(bytes)
    new Iterator[ArrowMessage]:
      private var pos = 8
      private var done = false

      def hasNext: Boolean =
        if done then false
        else if pos >= end then
          done = true
          false
        else true

      def next(): ArrowMessage =
        if !hasNext then throw new NoSuchElementException("no more Arrow messages")
        val found = readMessage(bytes, pos, end)
        pos = found._2
        found._1

  private def footerEnd(bytes: Array[Byte]): Int =
    if bytes.length >= 16 && isMagic(bytes, bytes.length - 8) then
      val footerLengthPos = bytes.length - 12
      val footerLength = intAt(bytes, footerLengthPos)
      if footerLength < 0 || footerLengthPos - footerLength < 8 then
        throw new ArrowFailure("Arrow file footer length out of bounds")
      footerLengthPos - footerLength
    else bytes.length

  private def isMagic(bytes: Array[Byte], at: Int): Boolean =
    if at < 0 || at + 8 > bytes.length then false
    else Magic.indices.forall(i => bytes(at + i) == Magic(i))

  private def intAt(bytes: Array[Byte], at: Int): Int =
    (bytes(at) & 0xff) | ((bytes(at + 1) & 0xff) << 8) | ((bytes(at + 2) & 0xff) << 16) |
      ((bytes(at + 3) & 0xff) << 24)

  private def pad8(amount: Int): Int = (8 - (amount % 8)) % 8

  private def readMessage(bytes: Array[Byte], pos: Int, end: Int): (ArrowMessage, Int) =
    if pos + 8 > end then throw new ArrowFailure(s"truncated Arrow message at offset $pos")
    if intAt(bytes, pos) != -1 then
      throw new ArrowFailure(s"Arrow message at offset $pos lacks the continuation marker")
    val metaLength = intAt(bytes, pos + 4)
    if metaLength < 0 || pos + 8 + metaLength > end then
      throw new ArrowFailure(s"truncated Arrow message metadata at offset $pos")
    val metaBytes = java.util.Arrays.copyOfRange(bytes, pos + 8, pos + 8 + metaLength)
    val message = Table.root(Table.wrap(metaBytes), 0)
    val bodyLength = message.long(4).getOrElse(0L)
    if bodyLength < 0 || bodyLength > Int.MaxValue then
      throw new ArrowFailure("Arrow message body length out of bounds")
    val bodyStart = pos + 8 + metaLength + pad8(metaLength)
    if bodyStart + bodyLength > end then
      throw new ArrowFailure(s"truncated Arrow message body at offset $pos")
    val body = java.util.Arrays.copyOfRange(bytes, bodyStart, bodyStart + bodyLength.toInt)
    val nextPos = bodyStart + bodyLength.toInt + pad8(bodyLength.toInt)
    (decode(message, body), nextPos)

  private def decode(message: Table, body: Array[Byte]): ArrowMessage =
    message.ubyte(0).fold(throw new ArrowFailure("Arrow Message without a header type")) { tag =>
      val header =
        message.table(1).getOrElse(throw new ArrowFailure("Arrow Message without a header"))
      tag match
        case 1 => SchemaMessage(ArrowSchema.fields(header), body)
        case 2 =>
          val batch =
            header.table(1).getOrElse(throw new ArrowFailure("DictionaryBatch without data"))
          DictionaryMessage(
            header.long(0).getOrElse(throw new ArrowFailure("DictionaryBatch without id")),
            recordBatch(batch),
            header.byte(2).fold(false)(_ != 0),
            body,
          )
        case 3 => BatchMessage(recordBatch(header), body)
        case other => throw new ArrowRefused(s"Arrow Message header type $other is not supported")
    }

  private def recordBatch(table: Table): RecordBatch =
    val length = table.int(0).getOrElse(throw new ArrowFailure("RecordBatch without length"))
    val nodes = table
      .vectorLength(1)
      .fold(Vector.empty[FieldNode])(count =>
        (0 until count).map { index =>
          val node = table.vectorTable(1, index)
          FieldNode(
            node.int(0).getOrElse(throw new ArrowFailure("FieldNode without length")),
            node.long(1).getOrElse(0L),
          )
        }.toVector,
      )
    val buffers = table
      .vectorLength(2)
      .fold(Vector.empty[Buffer])(count =>
        (0 until count).map { index =>
          val buf = table.vectorTable(2, index)
          Buffer(
            buf.long(0).getOrElse(throw new ArrowFailure("Buffer without offset")),
            buf.int(1).getOrElse(throw new ArrowFailure("Buffer without length")),
            buf.int(2).getOrElse(0),
            buf.long(3).getOrElse(0L),
          )
        }.toVector,
      )
    RecordBatch(length, nodes, buffers)

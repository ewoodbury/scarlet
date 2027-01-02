package com.ewoodbury.scarlet.parquet.internal

import com.ewoodbury.scarlet.core.internal.{
  HeapArrays,
  ScarletFailure,
  WideColumn,
  WideInput,
  WideNested,
}
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

/**
 * A struct, list or map column while its row group is read. Each leaf keeps its levels and has a
 * buffer with a slot for each place where a value could be. The offsets and nulls of the groups
 * around the leaves are counted from the levels at the end.
 */
@SuppressWarnings(Array("org.wartremover.warts.SeqApply", "org.wartremover.warts.Var"))
private[parquet] final class NestedBuffer(
    field: ColumnField,
    kind: ColumnKind.Nested,
    shape: NestedShape,
) extends ColumnBuffer:

  private val leaves = shape.leaves.map(new NestedLeaf(_))
  private val read = leaves.filter(_.isRead)

  def name: String = field.name
  def rows: Int = read.headOption.fold(0)(_.rows)

  def addAbsent(): Unit =
    throw new IllegalStateException(s"column '$name' takes no single rows")

  def read(file: ParquetFileReader, chunk: ParquetMeta.ColumnChunkMeta, group: Int): Unit =
    val expected = file.numRows(group) + rows
    if chunk.parts.size != leaves.size then
      throw ScarletFailure.user(
        s"row group $group, column '$name': the file has ${chunk.parts.size} of its " +
          s"${leaves.size} parts",
      )
    leaves.zip(chunk.parts).filter(_._1.isRead).foreach { (leaf, part) =>
      DamagedFile.guard(leaf.where(group))(leaf.read(file, part, group))
      if leaf.rows.toLong != expected then
        throw ScarletFailure.user(
          s"${leaf.where(group)}: the pages have ${leaf.rows} rows, the footer says $expected",
        )
    }

  def input: WideInput = WideInput.of(column)

  def select(rows: Array[Int], count: Int): WideInput =
    WideInput.of(column.copyRows(rows, count))

  private def column: WideColumn = build(field, shape, 0, 0, 0, rows)

  /**
   * The column of `part`, whose first leaf is `leaves(first)`, or nulls when none of it is read. A
   * slot for it is an entry with a definition level from `exists` and a repetition level up to
   * `repetition`. There are `slots`.
   */
  private def build(
      as: ColumnField,
      part: NestedShape,
      first: Int,
      exists: Int,
      repetition: Int,
      slots: Int,
  ): WideColumn =
    part.shown.fold(WideInput.allNull(as, slots).toColumn) { at =>
      build(as, part, leaves(first + at), first, exists, repetition, slots)
    }

  /** `leaf` is one that is read, and has the levels of `part`. */
  private def build(
      as: ColumnField,
      part: NestedShape,
      leaf: NestedLeaf,
      first: Int,
      exists: Int,
      repetition: Int,
      slots: Int,
  ): WideColumn =
    part match
      case _: NestedShape.Leaf =>
        val column = leaf.column(as.name)
        if column.length != slots then disagree()
        column
      case struct: NestedShape.Struct =>
        val present = new Array[Boolean](slots)
        var slot = 0
        var at = 0
        while at < leaf.entries do
          if leaf.starts(at, exists, repetition) then
            if slot >= slots then disagree()
            present(slot) = leaf.definition(at) >= struct.definition
            slot += 1
          at += 1
        if slot != slots then disagree()
        val children = placed(struct.children, first).zip(struct.kind.fields).map {
          case ((child, from), field) => build(field, child, from, exists, repetition, slots)
        }
        nested(as, struct.kind, Array.emptyIntArray, children, present)
      case list: NestedShape.Repeated =>
        val present = new Array[Boolean](slots)
        val offsets = new Array[Int](slots + 1)
        val element = list.definition + 1
        var slot = 0
        var elements = 0
        var at = 0
        while at < leaf.entries do
          if leaf.starts(at, exists, repetition) then
            if slot >= slots then disagree()
            offsets(slot) = elements
            present(slot) = leaf.definition(at) >= list.definition
            slot += 1
          if leaf.starts(at, element, list.repetition) then elements += 1
          at += 1
        if slot != slots then disagree()
        offsets(slots) = elements
        val children =
          placed(list.children, first).zip(namesOf(list.kind)).map { case ((child, from), name) =>
            build(ColumnField(name, child.kind), child, from, element, list.repetition, elements)
          }
        nested(as, list.kind, offsets, children, present)

  /** Each child with the place of its first leaf. */
  private def placed(children: Vector[NestedShape], first: Int): Vector[(NestedShape, Int)] =
    children.zip(children.scanLeft(first)((from, child) => from + child.leaves.size))

  private def namesOf(kind: ColumnKind.List | ColumnKind.Map): Vector[String] = kind match
    case ColumnKind.List(_) => Vector("element")
    case ColumnKind.Map(_, _) => Vector("key", "value")

  private def nested(
      as: ColumnField,
      of: ColumnKind.Nested,
      offsets: Array[Int],
      children: Vector[WideColumn],
      present: Array[Boolean],
  ): WideColumn =
    new WideNested(as, of, offsets, children, present, !present.contains(false))

  private def disagree(): Nothing =
    throw ScarletFailure.user(
      s"column '$name': the parts of the ${kind.label} do not fit together",
    )

/** The levels and values of one leaf of a nested column. */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private final class NestedLeaf(shape: NestedShape.Leaf):

  def isRead: Boolean = shape.read

  private val leaf = shape.schema
  private val values = ColumnBuffer.of(ColumnField(leaf.name, leaf.kind), leaf)

  // Level by level. The file's own checks keep both below 127.
  private var definitions = Array.emptyByteArray
  private var repetitions = Array.emptyByteArray
  private var count = 0
  private var started = 0

  /** Rows seen so far. */
  def rows: Int = started
  def entries: Int = count
  def definition(at: Int): Int = definitions(at).toInt

  /** Whether entry `at` starts a value of the group with these levels around it. */
  def starts(at: Int, exists: Int, repetition: Int): Boolean =
    definitions(at) >= exists && (shape.repetition == 0 || repetitions(at) <= repetition)

  def column(name: String): WideColumn = values.input.toColumn.renamed(name)

  def where(group: Int): String = s"row group $group, column '${leaf.name}'"

  def read(file: ParquetFileReader, chunk: ParquetMeta.ColumnChunkMeta, group: Int): Unit =
    val at = where(group)
    ParquetCompressionCodecs.requireSupported(chunk.codec, at)
    val start = chunk.dictionaryPageOffset.getOrElse(chunk.dataPageOffset)
    val end = file.chunkEndOf(start, chunk)
    var offset = start
    var remaining = chunk.numValues
    var dictionary = Option.empty[Dictionary]
    while remaining > 0 do
      if offset >= end then
        throw ScarletFailure.user(
          s"$at: the chunk ends with $remaining of its ${chunk.numValues} values unread",
        )
      val header = file.readHeader(offset, end, at)
      val page = offset + header.headerBytes
      val data = header.pageType != ParquetFormat.DictionaryPage
      if header.numValues < 0 || (data && header.numValues > remaining) then
        throw ScarletFailure.user(
          s"$at: a page has ${header.numValues} values, and $remaining of the chunk are left",
        )
      if header.compressedSize.toLong > end - page then
        throw ScarletFailure.user(s"$at: the file ends inside a page")
      header.pageType match
        case ParquetFormat.DictionaryPage =>
          dictionary = Some(file.dictionaryAt(chunk.codec, page, header, leaf, at))
        case ParquetFormat.DataPage =>
          holding(file, header.uncompressedSize) {
            dataPage(at, file.readPage(chunk.codec, page, header, at), header, dictionary)
          }
          remaining -= header.numValues
        case ParquetFormat.DataPageV2 =>
          holding(file, header.uncompressedSize) {
            dataPageV2(at, file, chunk.codec, page, header, dictionary)
          }
          remaining -= header.numValues
        case other => throw ScarletFailure.user(s"$at: page type $other is not supported")
      offset = page + header.compressedSize

  /** Reserves the page before its array is allocated, and gives the bytes back afterwards. */
  private def holding(file: ParquetFileReader, bytes: Int)(body: => Unit): Unit =
    val held = HeapArrays.bytes(math.max(bytes, 0), 1)
    file.building.add(held)
    try body
    finally file.building.add(-held)

  private def dataPage(
      where: String,
      page: Array[Byte],
      header: ParquetMeta.PageHeaderInfo,
      dictionary: Option[Dictionary],
  ): Unit =
    // Each section of levels has its length in front of it, and is left out when all are 0.
    def section(from: Int, max: Int): (Array[Int], Int) =
      if max == 0 then (Array.emptyIntArray, from)
      else
        val length =
          if page.length - from < 4 then -1 else Cursor(page, from).littleEndian(4).toInt
        if length < 0 || length > page.length - from - 4 then
          throw ScarletFailure.user(s"$where: a level section ends past the end of the page")
        (levels(where, page, from + 4, header.numValues, max), from + 4 + length)
    val (repeats, next) = section(0, shape.repetition)
    val (defines, from) = section(next, shape.definition)
    add(where, repeats, defines, page, from, header, dictionary)

  private def dataPageV2(
      where: String,
      file: ParquetFileReader,
      codec: Int,
      start: Long,
      header: ParquetMeta.PageHeaderInfo,
      dictionary: Option[Dictionary],
  ): Unit =
    val (repeated, defined) =
      (header.repetitionLevelByteLength, header.definitionLevelByteLength)
    val size = header.uncompressedSize.toLong - repeated - defined
    if header.numValues < 0 || repeated < 0 || defined < 0 || size < 0L ||
      repeated.toLong + defined > header.compressedSize
    then throw ScarletFailure.user(s"$where: a v2 data page has level lengths that do not fit it")
    def section(from: Long, length: Int, max: Int): Array[Int] =
      if max == 0 then Array.emptyIntArray
      else
        val bytes = new Array[Byte](length)
        file.readBytes(from, bytes, 0, length, where)
        levels(where, bytes, 0, header.numValues, max)
    val repeats = section(start, repeated, shape.repetition)
    val defines = section(start + repeated, defined, shape.definition)
    val values = ParquetV2Pages
      .decompressValues(where, codec, start, header, size.toInt, file.readBytes)
    add(where, repeats, defines, values, 0, header, dictionary)

  private def levels(
      where: String,
      bytes: Array[Byte],
      from: Int,
      count: Int,
      max: Int,
  ): Array[Int] =
    val found = Rle.decodeInts(bytes, from, count, 32 - Integer.numberOfLeadingZeros(max))
    var at = 0
    while at < found.length do
      if found(at) > max then
        throw ScarletFailure.user(s"$where: level ${found(at)} is above the maximum of $max")
      at += 1
    found

  /** Adds one page: its levels, and a slot for each value or null that has a place. */
  private def add(
      where: String,
      repeats: Array[Int],
      defines: Array[Int],
      page: Array[Byte],
      from: Int,
      header: ParquetMeta.PageHeaderInfo,
      dictionary: Option[Dictionary],
  ): Unit =
    val size = header.numValues
    val total = Math.addExact(count, size)
    if total > definitions.length then
      val room = math.max(total, math.min(definitions.length.toLong * 2L, Int.MaxValue - 8L).toInt)
      definitions = java.util.Arrays.copyOf(definitions, room)
      if shape.repetition > 0 then repetitions = java.util.Arrays.copyOf(repetitions, room)
    val filled = new Array[Int](size)
    var slots = 0
    var present = 0
    var at = 0
    while at < size do
      val defined = if shape.definition == 0 then 0 else defines(at)
      val repeated = if shape.repetition == 0 then 0 else repeats(at)
      if repeated == 0 then started += 1
      else if started == 0 then
        throw ScarletFailure.user(s"$where: the first value of the chunk does not start a row")
      definitions(count + at) = defined.toByte
      if shape.repetition > 0 then repetitions(count + at) = repeated.toByte
      if defined >= shape.exists then
        val value = if defined == shape.definition then 1 else 0
        filled(slots) = value
        present += value
        slots += 1
      at += 1
    count = total
    if slots > 0 then
      val levels = if slots == size then filled else java.util.Arrays.copyOf(filled, slots)
      // The levels are taken off, so the rest of the page is one of a column without nulls.
      val plain = leaf.copy(optional = false)
      val direct = header.encoding == ParquetFormat.Plain && leaf.stored == StoredForm.AsIs
      val coded = ParquetPageForms.encoding(header) != ParquetFormat.Plain
      val (bytes, begin) =
        if direct || coded then (page, from)
        else
          val rest = java.util.Arrays.copyOfRange(page, from, page.length)
          (ParquetPageForms.plain(where, plain, header.copy(numValues = present), rest), 0)
      ParquetPageValues.values(
        where,
        plain,
        values,
        bytes,
        begin,
        ParquetPageForms.encoding(header),
        dictionary,
        levels,
        slots,
        present,
      )

package com.ewoodbury.scarlet.parquet.internal

import com.ewoodbury.scarlet.core.BinaryBytes

import ParquetBufferWrites.*

/** Writes the values of data pages into column buffers. */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[parquet] object ParquetPageValues:

  /**
   * One data page: definition levels first (when the leaf is optional), then the values, and the
   * two interleave into the buffer in one pass so null slots land in row order.
   */
  def page(
      where: String,
      leaf: LeafSchema,
      buffer: ColumnBuffer,
      page: Array[Byte],
      header: ParquetMeta.PageHeaderInfo,
      dictionary: Option[Dictionary],
  ): Unit =
    val count = header.numValues
    if count > 0 then
      // A data page v1 length-prefixes its definition-level section: four little-endian bytes of
      // byte count, then the RLE/bit-packed runs at bit width one for a flat optional leaf.
      val defLength =
        if leaf.optional then
          val length = Cursor(page, 0).littleEndian(4).toInt
          if length < 0 || 4 + length > page.length then
            throw new IllegalArgumentException(
              s"$where: the definition-level section claims $length bytes, past the end of the page",
            )
          length
        else 0
      val ones = leaf.optional && defLength >= 2 && Rle.allOnes(page, 4, count)
      val levels =
        if leaf.optional && !ones then
          val (decoded, end) = Rle.decodeIntsEnd(page, 4, count, 1)
          if end != 4 + defLength then
            throw new IllegalArgumentException(
              s"$where: the definition-level section decodes to $end bytes, its length says ${4 + defLength}",
            )
          decoded
        else Array.emptyIntArray
      var nonNull = 0
      if leaf.optional && !ones then
        var index = 0
        while index < count do
          if levels(index) == 1 then nonNull += 1
          index += 1
      else nonNull = count
      val valueStart = if leaf.optional then 4 + defLength else 0
      values(
        where,
        leaf,
        buffer,
        page,
        valueStart,
        ParquetPageForms.encoding(header),
        dictionary,
        levels,
        count,
        nonNull,
      )

  /**
   * The values of a page from `valueStart`, for `count` slots of which `nonNull` have a value.
   * `levels` has 0 for each empty slot and 1 for the others. It is not read when no slot is empty.
   */
  def values(
      where: String,
      leaf: LeafSchema,
      buffer: ColumnBuffer,
      page: Array[Byte],
      valueStart: Int,
      encoding: Int,
      dictionary: Option[Dictionary],
      levels: Array[Int],
      count: Int,
      nonNull: Int,
  ): Unit =
    val allPresent = nonNull == count
    encoding match
      case ParquetFormat.Plain =>
        leaf.physical match
          case ParquetFormat.TypeBoolean =>
            // Boolean PLAIN packs bits; decode the run into its own array first.
            val values = new Array[Boolean](nonNull)
            var at = 0
            val cursor = Cursor(page, valueStart)
            PlainCodecs.readBool(cursor, nonNull, v => { values(at) = v; at += 1 })
            if allPresent then
              var row = 0
              while row < count do
                addBool(where, buffer, values(row))
                row += 1
            else walkLevels(buffer, levels)(slot => addBool(where, buffer, values(slot)))
          case _ =>
            decodePlain(where, leaf, buffer, page, valueStart, levels, allPresent, nonNull)
      case ParquetFormat.RleDictionary | ParquetFormat.PlainDictionary =>
        val dict = dictionary.getOrElse(
          throw new IllegalArgumentException(
            s"$where: a dictionary-encoded page has no dictionary",
          ),
        )
        // Dictionary indices are RLE/bit-packed hybrid runs prefixed by one byte holding
        // their bit width; it is not derived from the dictionary size.
        if nonNull > 0 && valueStart >= page.length then
          throw new IllegalArgumentException(
            s"$where: a dictionary-encoded page ends before its index bit-width byte",
          )
        val indexWidth = if nonNull > 0 then page(valueStart) & 0xff else 0
        if indexWidth > 32 then
          throw new IllegalArgumentException(
            s"$where: dictionary index bit width $indexWidth is above 32",
          )
        val indices = Rle.decodeInts(page, valueStart + 1, nonNull, indexWidth)
        writeDictionary(where, leaf, buffer, dict, indices, levels, allPresent, nonNull)
      case other =>
        throw new IllegalArgumentException(s"$where: value encoding $other is not supported")

  /** Writes dictionary indices into the matching typed buffer, validating each index. */
  private inline def emitDictionary(
      where: String,
      buffer: ColumnBuffer,
      size: Int,
      indices: Array[Int],
      levels: Array[Int],
      allPresent: Boolean,
      nonNull: Int,
  )(inline emit: Int => Unit): Unit =
    if allPresent then
      var slot = 0
      while slot < nonNull do
        val index = indices(slot)
        if java.lang.Integer.compareUnsigned(index, size) >= 0 then
          throw new IllegalArgumentException(
            s"$where: dictionary index $index is outside the $size-entry dictionary",
          )
        emit(index)
        slot += 1
    else
      var slot = 0
      var row = 0
      while row < levels.length do
        if levels(row) == 0 then buffer.addAbsent()
        else
          val index = indices(slot)
          if java.lang.Integer.compareUnsigned(index, size) >= 0 then
            throw new IllegalArgumentException(
              s"$where: dictionary index $index is outside the $size-entry dictionary",
            )
          emit(index)
          slot += 1
        row += 1

  def writeDictionary(
      where: String,
      leaf: LeafSchema,
      buffer: ColumnBuffer,
      dict: Dictionary,
      indices: Array[Int],
      levels: Array[Int],
      allPresent: Boolean,
      nonNull: Int,
  ): Unit =
    (leaf.physical, dict, buffer) match
      case (ParquetFormat.TypeInt32, Dictionary.Ints(values, _), typed: IntValueBuffer) =>
        if allPresent then typed.addIndexedInts(values, indices, nonNull, where)
        else
          emitDictionary(where, buffer, dict.size, indices, levels, allPresent, nonNull)(index =>
            typed.add(values(index).toInt),
          )
      case (
            ParquetFormat.TypeFixed,
            Dictionary.Wides(highs, lows),
            typed: WideDecimalBuffer,
          ) =>
        if allPresent then typed.addIndexedWides(highs, lows, indices, nonNull, where)
        else
          emitDictionary(where, buffer, dict.size, indices, levels, allPresent, nonNull)(index =>
            typed.add(highs(index), lows(index)),
          )
      case (
            ParquetFormat.TypeInt32 | ParquetFormat.TypeInt64 | ParquetFormat.TypeFixed,
            Dictionary.Ints(values, decimalValid),
            typed: DecimalBuffer,
          ) =>
        if allPresent then
          typed.addIndexedValidatedLongs(values, indices, nonNull, where, decimalValid)
        else
          emitDictionary(where, buffer, dict.size, indices, levels, allPresent, nonNull)(index =>
            if decimalValid then typed.addValidated(values(index)) else typed.add(values(index)),
          )
      case (
            ParquetFormat.TypeInt64 | ParquetFormat.TypeFixed,
            Dictionary.Ints(values, _),
            typed: Int64Buffer,
          ) =>
        if allPresent then typed.addIndexedLongs(values, indices, nonNull, where)
        else
          emitDictionary(where, buffer, dict.size, indices, levels, allPresent, nonNull)(index =>
            typed.add(values(index)),
          )
      case (
            ParquetFormat.TypeInt64 | ParquetFormat.TypeFixed,
            Dictionary.Ints(values, _),
            typed: TimestampBuffer,
          ) =>
        emitDictionary(where, buffer, dict.size, indices, levels, allPresent, nonNull)(index =>
          typed.add(values(index)),
        )
      case (
            ParquetFormat.TypeInt32 | ParquetFormat.TypeInt64,
            Dictionary.Ints(values, _),
            typed: TimeBuffer,
          ) =>
        emitDictionary(where, buffer, dict.size, indices, levels, allPresent, nonNull)(index =>
          typed.add(values(index)),
        )
      case (ParquetFormat.TypeDouble, Dictionary.Doubles(values), typed: Float64Buffer) =>
        emitDictionary(where, buffer, dict.size, indices, levels, allPresent, nonNull)(index =>
          typed.add(values(index)),
        )
      case (ParquetFormat.TypeFloat, Dictionary.Floats(values), typed: Float32Buffer) =>
        emitDictionary(where, buffer, dict.size, indices, levels, allPresent, nonNull)(index =>
          typed.add(values(index)),
        )
      case (ParquetFormat.TypeBoolean, Dictionary.Bools(values), typed: BoolBuffer) =>
        emitDictionary(where, buffer, dict.size, indices, levels, allPresent, nonNull)(index =>
          typed.add(values(index)),
        )
      case (ParquetFormat.TypeByteArray, Dictionary.Strings(entries), typed: Utf8Buffer) =>
        val values = entries.texts
        if allPresent then typed.addIndexedStrings(values, indices, nonNull, where)
        else
          emitDictionary(where, buffer, dict.size, indices, levels, allPresent, nonNull)(index =>
            typed.addFromDictionary(values, index),
          )
      case (ParquetFormat.TypeByteArray, Dictionary.Texts(values), typed: BinaryBuffer) =>
        emitDictionary(where, buffer, dict.size, indices, levels, allPresent, nonNull)(index =>
          typed.add(BinaryBytes(values(index))),
        )
      case (ParquetFormat.TypeByteArray, Dictionary.Texts(values), typed: Utf8Buffer) =>
        emitDictionary(where, buffer, dict.size, indices, levels, allPresent, nonNull)(index =>
          typed.add(values(index), 0, values(index).length),
        )
      case (ParquetFormat.TypeFixed, Dictionary.Uuids(msbs, lssbs), typed: UuidBuffer) =>
        emitDictionary(where, buffer, dict.size, indices, levels, allPresent, nonNull)(index =>
          typed.add(msbs(index), lssbs(index)),
        )
      case _ =>
        var check = 0
        while check < nonNull do
          val index = indices(check)
          if java.lang.Integer.compareUnsigned(index, dict.size) >= 0 then
            throw new IllegalArgumentException(
              s"$where: dictionary index $index is outside the ${dict.size}-entry dictionary",
            )
          check += 1
        if allPresent then
          var slot = 0
          while slot < nonNull do
            addFromDictionary(where, leaf, buffer, dict, indices(slot))
            slot += 1
        else
          walkLevels(buffer, levels)(slot =>
            addFromDictionary(where, leaf, buffer, dict, indices(slot)),
          )

  private inline def forPlain(
      buffer: ColumnBuffer,
      levels: Array[Int],
      allPresent: Boolean,
      nonNull: Int,
  )(inline readOne: => Unit): Unit =
    if allPresent then
      var slot = 0
      while slot < nonNull do
        readOne
        slot += 1
    else
      var row = 0
      while row < levels.length do
        if levels(row) == 0 then buffer.addAbsent()
        else readOne
        row += 1

  def decodePlain(
      where: String,
      leaf: LeafSchema,
      buffer: ColumnBuffer,
      page: Array[Byte],
      valueStart: Int,
      levels: Array[Int],
      allPresent: Boolean,
      nonNull: Int,
  ): Unit =
    val cursor = Cursor(page, valueStart)
    leaf.physical match
      case ParquetFormat.TypeInt32 =>
        buffer match
          case typed: Int32Buffer =>
            if allPresent then typed.addPlainInts(page, valueStart, nonNull)
            else
              forPlain(buffer, levels, allPresent, nonNull)(
                typed.add(cursor.littleEndian(4).toInt),
              )
          case typed: DecimalBuffer =>
            if allPresent then typed.addPlainInt32s(page, valueStart, nonNull)
            else
              forPlain(buffer, levels, allPresent, nonNull)(
                typed.add(cursor.littleEndian(4).toInt.toLong),
              )
          case typed: DateBuffer =>
            if allPresent then typed.addPlainInts(page, valueStart, nonNull)
            else
              forPlain(buffer, levels, allPresent, nonNull)(
                typed.add(cursor.littleEndian(4).toInt),
              )
          case typed: TimeBuffer =>
            forPlain(buffer, levels, allPresent, nonNull)(typed.add(cursor.littleEndian(4)))
          case _ => addInt(where, buffer, 0)
      case ParquetFormat.TypeInt64 =>
        buffer match
          case typed: Int64Buffer =>
            if allPresent then typed.addPlainLongs(page, valueStart, nonNull)
            else forPlain(buffer, levels, allPresent, nonNull)(typed.add(cursor.littleEndian(8)))
          case typed: DecimalBuffer =>
            if allPresent then typed.addPlainLongs(page, valueStart, nonNull)
            else forPlain(buffer, levels, allPresent, nonNull)(typed.add(cursor.littleEndian(8)))
          case typed: TimestampBuffer =>
            forPlain(buffer, levels, allPresent, nonNull)(typed.add(cursor.littleEndian(8)))
          case typed: TimeBuffer =>
            forPlain(buffer, levels, allPresent, nonNull)(typed.add(cursor.littleEndian(8)))
          case _ => addLong(where, buffer, 0L)
      case ParquetFormat.TypeDouble =>
        buffer match
          case typed: Float64Buffer =>
            forPlain(buffer, levels, allPresent, nonNull)(
              typed.add(java.lang.Double.longBitsToDouble(cursor.littleEndian(8))),
            )
          case _ => addDouble(where, buffer, 0.0)
      case ParquetFormat.TypeFloat =>
        buffer match
          case typed: Float32Buffer =>
            forPlain(buffer, levels, allPresent, nonNull)(
              typed.add(java.lang.Float.intBitsToFloat(cursor.littleEndian(4).toInt)),
            )
          case _ => addFloat(where, buffer, 0.0f)
      case ParquetFormat.TypeByteArray =>
        buffer match
          case typed: BinaryBuffer =>
            forPlain(buffer, levels, allPresent, nonNull) {
              val length = cursor.littleEndian(4).toInt
              val bytes =
                java.util.Arrays.copyOfRange(
                  cursor.bytes,
                  cursor.position,
                  cursor.position + length,
                )
              cursor.advance(length)
              typed.add(BinaryBytes.ofStored(bytes))
            }
          case typed: Utf8Buffer =>
            forPlain(buffer, levels, allPresent, nonNull) {
              val length = cursor.littleEndian(4).toInt
              val from = cursor.position
              cursor.advance(length)
              typed.add(cursor.bytes, from, from + length)
            }
          case _ => addText(where, buffer, "")
      case ParquetFormat.TypeFixed =>
        val byteLength = leaf.typeLength.getOrElse(
          throw new IllegalArgumentException(s"$where: a FIXED leaf without a type length"),
        )
        buffer match
          case typed: UuidBuffer =>
            forPlain(buffer, levels, allPresent, nonNull) {
              val bytes = PlainCodecs.readFixedBytes(cursor, byteLength)
              typed.add(bigEndian(bytes, 0), bigEndian(bytes, 8))
            }
          case typed: Int64Buffer =>
            forPlain(buffer, levels, allPresent, nonNull)(
              typed.add(PlainCodecs.readFixedLong(cursor, byteLength)),
            )
          case typed: DecimalBuffer =>
            forPlain(buffer, levels, allPresent, nonNull)(
              typed.add(PlainCodecs.readFixedLong(cursor, byteLength)),
            )
          case typed: WideDecimalBuffer =>
            forPlain(buffer, levels, allPresent, nonNull)(
              typed.addFixed(cursor, byteLength),
            )
          case typed: TimestampBuffer =>
            forPlain(buffer, levels, allPresent, nonNull)(
              typed.add(PlainCodecs.readFixedLong(cursor, byteLength)),
            )
          case _ => addLong(where, buffer, 0L)
      case other =>
        throw new IllegalArgumentException(
          s"$where: PLAIN values of physical type $other are not supported",
        )

  /**
   * Walks the definition levels: absent levels add null slots, present levels run `present` with
   * the present-value ordinal.
   */
  private def walkLevels(buffer: ColumnBuffer, levels: Array[Int])(
      present: Int => Unit,
  ): Unit =
    var slot = 0
    var index = 0
    while index < levels.length do
      if levels(index) == 0 then buffer.addAbsent()
      else
        present(slot)
        slot += 1
      index += 1

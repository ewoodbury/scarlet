package com.ewoodbury.scarlet.columnar.internal

import java.util.Arrays

import com.ewoodbury.scarlet.core.internal.*

/**
 * UTF-16 length, a 1-based slice, and the case and trim maps of a string column.
 *
 * A null cell stays null. An empty string has length zero. `"é"` has length 1 and `"e\u0301"` has
 * length 2. `slice` uses those same units. A start past the end is empty. The end is exclusive and
 * clamped to the string length. `upper`, `lower`, `trim`, `concat`, `left`, `right`, `startsWith`,
 * `endsWith`, `position`, `replace`, `translate`, `ascii`, `chr`, `splitPart`, `repeat`,
 * `reverse`, `lpad`, `rpad`, and `concatWs` use [[com.ewoodbury.scarlet.core.internal.TextRule]].
 */
@SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.IsInstanceOf"))
private[scarlet] object WideText:

  def length(column: Column, count: Int): Int32Column = column match
    case texts: DictUtf8Column =>
      val values = new Array[Int](count)
      val dictionary = texts.texts
      val codes = texts.codes
      val allPresent = dense(texts, count)
      // A dictionary no larger than the batch is measured once. A wider dictionary is measured
      // per live row, so an unused entry is not measured. Presence is the input bitmap: a dense
      // prefix is all-valid, and any other prefix is copied instead of packed again.
      if dictionary.length <= count then
        val lengths = new Array[Int](dictionary.length)
        var code = 0
        while code < dictionary.length do
          lengths(code) = dictionary.units(code)
          code += 1
        writeLengths(texts, codes, lengths, values, count, allPresent)
      else writeRowLengths(texts, dictionary, codes, values, count, allPresent)
      Int32Column.of(values, presence(texts, count, allPresent), count)
    case other =>
      throw ScarletFailure.unsupported(s"length of ${other.logicalType} is not supported")

  def slice(column: Column, start: Int, units: Int, count: Int): DictUtf8Column = column match
    case texts: DictUtf8Column if texts.texts.encoded && texts.texts.ascii && start >= 1 =>
      sliceBytes(texts, start, units, count)
    case texts: DictUtf8Column =>
      TextRows.of(count) { rows =>
        var row = 0
        while row < count do
          if texts.isValid(row) then
            val _ = rows.add(row, TextRule.slice(texts.texts(texts.codes(row)), start, units))
          row += 1
      }
    case other =>
      throw ScarletFailure.unsupported(s"substring of ${other.logicalType} is not supported")

  /** [[slice]] of ASCII bytes. It makes no string, neither of a text nor of its slice. */
  private def sliceBytes(
      column: DictUtf8Column,
      start: Int,
      units: Int,
      count: Int,
  ): DictUtf8Column =
    val texts = column.texts
    val made = new TextGather(count)
    val codes = new Array[Int](count)
    var whole = new Array[Byte](64)
    var row = 0
    while row < count do
      if column.isValid(row) then
        val code = column.codes(row)
        val size = texts.size(code)
        if size > whole.length then whole = new Array[Byte](math.max(size, whole.length * 2))
        texts.copyTo(code, whole, 0)
        val from = math.min(start - 1, size)
        val until = math.min(from.toLong + math.max(units, 0), size.toLong).toInt
        codes(row) = made.add(whole, from, until)
      row += 1
    val (sliced, hashes) = made.take()
    DictUtf8Column.hashed(
      sliced,
      hashes,
      codes,
      Validity.copyPrefix(column.validity, count),
      count,
    )

  def host(column: Column, count: Int): DictUtf8Column = column match
    case texts: DictUtf8Column =>
      val dictionary = texts.texts
      val codes = texts.codes
      if dictionary.length <= count then hostDictionary(texts, dictionary, codes, count)
      else hostRows(texts, dictionary, codes, count)
    case other =>
      throw ScarletFailure.unsupported(s"replace of ${other.logicalType} is not supported")

  def upper(column: Column, count: Int): DictUtf8Column = column match
    case texts: DictUtf8Column if asciiMapped(texts, count) =>
      asciiCase(texts, count, upper = true)
    case _ => transform(column, count, "upper", TextRule.upper)

  def lower(column: Column, count: Int): DictUtf8Column = column match
    case texts: DictUtf8Column if asciiMapped(texts, count) =>
      asciiCase(texts, count, upper = false)
    case _ => transform(column, count, "lower", TextRule.lower)

  private def asciiMapped(texts: DictUtf8Column, count: Int): Boolean =
    val dictionary = texts.texts
    dictionary.encoded && dictionary.ascii && dictionary.length > 0 && dictionary.length <= count

  /** Uppercase or lowercase ASCII bytes in the dictionary once, then remap the row codes. */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def asciiCase(texts: DictUtf8Column, count: Int, upper: Boolean): DictUtf8Column =
    val dictionary = texts.texts
    val length = dictionary.length
    val made = new TextGather(length)
    val mapped = new Array[Int](length)
    var scratch = new Array[Byte](64)
    var code = 0
    while code < length do
      val size = dictionary.size(code)
      if size > scratch.length then scratch = new Array[Byte](math.max(size, scratch.length * 2))
      dictionary.copyTo(code, scratch, 0)
      var at = 0
      while at < size do
        val byte = scratch(at) & 0xff
        if upper then
          if byte >= 97 && byte <= 122 then scratch(at) = (byte - 32).toByte
        else if byte >= 65 && byte <= 90 then scratch(at) = (byte + 32).toByte
        at += 1
      mapped(code) = made.add(scratch, 0, size)
      code += 1
    val (result, hashes) = made.take()
    val codes = new Array[Int](count)
    val allPresent = dense(texts, count)
    val source = texts.codes
    if allPresent then
      var row = 0
      while row < count do
        codes(row) = mapped(source(row))
        row += 1
    else
      val words = presentWords(texts, count)
      var row = 0
      while row < count do
        if Validity.isSet(words, row) then codes(row) = mapped(source(row))
        row += 1
    DictUtf8Column.hashed(result, hashes, codes, presence(texts, count, allPresent), count)

  def reverse(column: Column, count: Int): DictUtf8Column =
    transform(column, count, "reverse", TextRule.reverse)

  /**
   * Lowercase hex MD5 of the UTF-8 bytes, matching DuckDB. One digest per batch, hashed once per
   * dictionary entry.
   */
  def md5(column: Column, count: Int): DictUtf8Column = column match
    case texts: DictUtf8Column =>
      val digest = java.security.MessageDigest.getInstance("MD5")
      mapped(
        texts,
        count,
        text =>
          digest.reset()
          digest.update(text.getBytes(java.nio.charset.StandardCharsets.UTF_8))
          hexDigest(digest.digest()),
      )
    case other =>
      throw ScarletFailure.unsupported(s"md5 of ${other.logicalType} is not supported")

  private val hexDigits: Array[Char] =
    Array('0', '1', '2', '3', '4', '5', '6', '7', '8', '9', 'a', 'b', 'c', 'd', 'e', 'f')

  private def hexDigest(bytes: Array[Byte]): String =
    val chars = new Array[Char](bytes.length * 2)
    var at = 0
    while at < bytes.length do
      val byte = bytes(at) & 0xff
      chars(at * 2) = hexDigits(byte >>> 4)
      chars(at * 2 + 1) = hexDigits(byte & 0x0f)
      at += 1
    new String(chars)

  def lpad(column: Column, width: Column, pad: Column, count: Int): DictUtf8Column =
    padTo(column, width, pad, count, "lpad", TextRule.lpad)

  def rpad(column: Column, width: Column, pad: Column, count: Int): DictUtf8Column =
    padTo(column, width, pad, count, "rpad", TextRule.rpad)

  def trim(column: Column, end: TextTrim, count: Int): DictUtf8Column =
    transform(column, count, "trim", text => TextRule.trim(text, end))

  def trim(column: Column, chars: Column, end: TextTrim, count: Int): DictUtf8Column =
    (column, chars) match
      case (texts: DictUtf8Column, cuts: DictUtf8Column) =>
        TextRows.of(count) { rows =>
          var row = 0
          while row < count do
            if texts.isValid(row) && cuts.isValid(row) then
              val _ = rows.add(
                row,
                TextRule.trim(
                  texts.texts(texts.codes(row)),
                  end,
                  cuts.texts(cuts.codes(row)),
                ),
              )
            row += 1
        }
      case (other, _) =>
        throw ScarletFailure.unsupported(s"trim of ${other.logicalType} is not supported")

  def left(column: Column, counts: Column, count: Int): DictUtf8Column =
    end(column, counts, count, "left", TextRule.left)

  def right(column: Column, counts: Column, count: Int): DictUtf8Column =
    end(column, counts, count, "right", TextRule.right)

  def concat(left: Column, right: Column, skipNull: Boolean, count: Int): DictUtf8Column =
    (left, right) match
      case (leftText: DictUtf8Column, rightText: DictUtf8Column) =>
        TextRows.of(count) { rows =>
          var row = 0
          while row < count do
            val leftOn = leftText.isValid(row)
            val rightOn = rightText.isValid(row)
            if leftOn && rightOn then
              val _ = rows.add(
                row,
                TextRule.concat(
                  leftText.texts(leftText.codes(row)),
                  rightText.texts(rightText.codes(row)),
                ),
              )
            else if skipNull && leftOn then
              val _ = rows.add(row, leftText.texts(leftText.codes(row)))
            else if skipNull && rightOn then
              val _ = rows.add(row, rightText.texts(rightText.codes(row)))
            else if skipNull then
              val _ = rows.add(row, "")
            row += 1
        }
      case (other, _) =>
        throw ScarletFailure.unsupported(s"concat of ${other.logicalType} is not supported")

  def concatWs(sep: Column, parts: Vector[Column], count: Int): DictUtf8Column =
    (sep, utf8Parts(parts, Vector.empty)) match
      case (sepText: DictUtf8Column, Right(texts)) =>
        TextRows.of(count) { rows =>
          val picked = new Array[String](texts.length)
          var row = 0
          while row < count do
            if sepText.isValid(row) then
              var pickedCount = 0
              val parts = texts.iterator
              while parts.hasNext do
                val text = parts.next()
                if text.isValid(row) then
                  picked(pickedCount) = text.texts(text.codes(row))
                  pickedCount += 1
              val _ = rows.add(
                row,
                TextRule.concatWs(
                  sepText.texts(sepText.codes(row)),
                  picked.view.slice(0, pickedCount).toVector,
                ),
              )
            row += 1
        }
      case (other, Left(bad)) =>
        val kind =
          if other.isInstanceOf[DictUtf8Column] then bad.logicalType else other.logicalType
        throw ScarletFailure.unsupported(s"concat_ws of $kind is not supported")
      case (other, _) =>
        throw ScarletFailure.unsupported(s"concat_ws of ${other.logicalType} is not supported")

  /**
   * An int per dictionary entry is enough to remember a host already extracted. Past this, each
   * live row is extracted on its own so an unused entry of a huge dictionary is not stored.
   */
  private val HostCodeMap = 1 << 20

  private def writeLengths(
      texts: DictUtf8Column,
      codes: Array[Int],
      lengths: Array[Int],
      values: Array[Int],
      count: Int,
      allPresent: Boolean,
  ): Unit =
    var row = 0
    if allPresent then
      while row < count do
        values(row) = lengths(codes(row))
        row += 1
    else
      val words = presentWords(texts, count)
      while row < count do
        if Validity.isSet(words, row) then values(row) = lengths(codes(row))
        row += 1

  private def writeRowLengths(
      texts: DictUtf8Column,
      dictionary: Texts,
      codes: Array[Int],
      values: Array[Int],
      count: Int,
      allPresent: Boolean,
  ): Unit =
    var row = 0
    if allPresent then
      while row < count do
        values(row) = dictionary.units(codes(row))
        row += 1
    else
      val words = presentWords(texts, count)
      while row < count do
        if Validity.isSet(words, row) then values(row) = dictionary.units(codes(row))
        row += 1

  private def hostDictionary(
      texts: DictUtf8Column,
      dictionary: Texts,
      codes: Array[Int],
      count: Int,
  ): DictUtf8Column =
    val mapped = new Array[Int](dictionary.length)
    val stored = DictUtf8Column.Words.withExpected(dictionary.length)
    var code = 0
    while code < dictionary.length do
      mapped(code) = stored.intern(HostText.extract(dictionary(code)))
      code += 1
    val outCodes = new Array[Int](count)
    val allPresent = dense(texts, count)
    var row = 0
    if allPresent then
      while row < count do
        outCodes(row) = mapped(codes(row))
        row += 1
    else
      val words = presentWords(texts, count)
      while row < count do
        if Validity.isSet(words, row) then outCodes(row) = mapped(codes(row))
        row += 1
    DictUtf8Column.of(stored.toArray, outCodes, presence(texts, count, allPresent), count)

  private def hostRows(
      texts: DictUtf8Column,
      dictionary: Texts,
      codes: Array[Int],
      count: Int,
  ): DictUtf8Column =
    val expected = math.max(math.min(dictionary.length, count), 1)
    val stored = DictUtf8Column.Words.withExpected(expected)
    val outCodes = new Array[Int](count)
    val allPresent = dense(texts, count)
    if dictionary.length <= HostCodeMap then
      val mapped = new Array[Int](dictionary.length)
      Arrays.fill(mapped, -1)
      var row = 0
      if allPresent then
        while row < count do
          outCodes(row) = mappedHost(mapped, stored, dictionary, codes(row))
          row += 1
      else
        val words = presentWords(texts, count)
        while row < count do
          if Validity.isSet(words, row) then
            outCodes(row) = mappedHost(mapped, stored, dictionary, codes(row))
          row += 1
    else
      var row = 0
      if allPresent then
        while row < count do
          outCodes(row) = stored.intern(HostText.extract(dictionary(codes(row))))
          row += 1
      else
        val words = presentWords(texts, count)
        while row < count do
          if Validity.isSet(words, row) then
            outCodes(row) = stored.intern(HostText.extract(dictionary(codes(row))))
          row += 1
    DictUtf8Column.of(stored.toArray, outCodes, presence(texts, count, allPresent), count)

  private def mappedHost(
      mapped: Array[Int],
      stored: DictUtf8Column.Words,
      dictionary: Texts,
      code: Int,
  ): Int =
    val known = mapped(code)
    if known >= 0 then known
    else
      val fresh = stored.intern(HostText.extract(dictionary(code)))
      mapped(code) = fresh
      fresh

  /** A dense prefix is a new all-valid bitmap. Any other prefix keeps the bits already packed. */
  private def presence(texts: DictUtf8Column, count: Int, allPresent: Boolean): Validity =
    if allPresent then Validity.allValid(count) else Validity.copyPrefix(texts.validity, count)

  private def presentWords(texts: DictUtf8Column, count: Int): Array[Long] =
    require(
      count <= texts.validity.capacity,
      s"count $count outside validity capacity ${texts.validity.capacity}",
    )
    texts.validity.words

  /** Every live row is present. A count past the bitmap is not dense. */
  private def dense(texts: DictUtf8Column, count: Int): Boolean =
    count <= texts.validity.capacity && Validity.livePresent(texts.validity, count)

  private def utf8Parts(
      parts: Vector[Column],
      acc: Vector[DictUtf8Column],
  ): Either[Column, Vector[DictUtf8Column]] =
    parts match
      case col +: rest =>
        col match
          case text: DictUtf8Column => utf8Parts(rest, acc :+ text)
          case other => Left[Column, Vector[DictUtf8Column]](other)
      case _ => Right[Column, Vector[DictUtf8Column]](acc)

  private def end(
      column: Column,
      counts: Column,
      count: Int,
      name: String,
      take: (String, Int) => String,
  ): DictUtf8Column =
    column match
      case texts: DictUtf8Column =>
        counts match
          case units: Int32Column =>
            cut(
              texts,
              count,
              row => take(texts.texts(texts.codes(row)), units.values(row)),
              units.isValid,
            )
          case units: Int64Column =>
            cut(
              texts,
              count,
              row => take(texts.texts(texts.codes(row)), unitsOf(units.values(row))),
              units.isValid,
            )
          case other =>
            throw ScarletFailure.unsupported(
              s"$name count of ${other.logicalType} is not supported",
            )
      case other =>
        throw ScarletFailure.unsupported(s"$name of ${other.logicalType} is not supported")

  private def cut(
      texts: DictUtf8Column,
      count: Int,
      takeAt: Int => String,
      countOn: Int => Boolean,
  ): DictUtf8Column =
    TextRows.of(count) { rows =>
      var row = 0
      while row < count do
        if texts.isValid(row) && countOn(row) then
          val _ = rows.add(row, takeAt(row))
        row += 1
    }

  private def unitsOf(value: Long): Int =
    if value > Int.MaxValue then Int.MaxValue
    else if value < Int.MinValue then Int.MinValue
    else value.toInt

  private def transform(
      column: Column,
      count: Int,
      name: String,
      map: String => String,
  ): DictUtf8Column = column match
    case texts: DictUtf8Column =>
      mapped(texts, count, map)
    case other =>
      throw ScarletFailure.unsupported(s"$name of ${other.logicalType} is not supported")

  /** `map` of each row. An entry that several rows have is mapped once. */
  private def mapped(texts: DictUtf8Column, count: Int, map: String => String): DictUtf8Column =
    val source = texts.texts
    TextRows.of(count) { rows =>
      // The code that each entry got plus one, unless there are more entries than rows.
      val known = new Array[Int](if source.length <= count then source.length else 0)
      var row = 0
      while row < count do
        if texts.isValid(row) then
          val code = texts.codes(row)
          if known.length == 0 then
            val _ = rows.add(row, map(source(code)))
          else if known(code) == 0 then known(code) = rows.add(row, map(source(code))) + 1
          else
            val _ = rows.put(row, known(code) - 1)
        row += 1
    }

  def startsWith(column: Column, prefix: Column, count: Int): BoolColumn =
    affix(column, prefix, count, "starts_with", TextRule.startsWith)

  def endsWith(column: Column, suffix: Column, count: Int): BoolColumn =
    affix(column, suffix, count, "ends_with", TextRule.endsWith)

  def contains(column: Column, needle: Column, count: Int): BoolColumn =
    affix(column, needle, count, "contains", TextRule.contains)

  /**
   * Partial `regexp_matches`: true when the pattern matches anywhere in the string, as DuckDB
   * returns. The pattern is compiled once per batch and tested once per dictionary entry when the
   * dictionary is no larger than the batch, else once per live row. A null input stays null. An
   * invalid pattern throws the `java.util.regex` error, as DuckDB errors.
   */
  def regexpMatches(column: Column, pattern: String, count: Int): BoolColumn =
    column match
      case texts: DictUtf8Column =>
        val compiled = java.util.regex.Pattern.compile(pattern)
        val values = new Array[Byte](count)
        val present = new Array[Boolean](count)
        if texts.texts.length <= count then
          val hits = new Array[Boolean](texts.texts.length)
          var code = 0
          while code < hits.length do
            hits(code) = compiled.matcher(texts.texts(code)).find()
            code += 1
          var row = 0
          while row < count do
            if texts.isValid(row) then
              present(row) = true
              if hits(texts.codes(row)) then values(row) = 1.toByte
            row += 1
        else
          var row = 0
          while row < count do
            if texts.isValid(row) then
              present(row) = true
              if compiled.matcher(texts.texts(texts.codes(row))).find() then values(row) = 1.toByte
            row += 1
        BoolColumn.of(values, Validity.pack(count, at => present(at)), count)
      case other =>
        throw ScarletFailure.unsupported(
          s"regexp_matches of ${other.logicalType} is not supported",
        )

  def position(column: Column, needle: Column, count: Int): Int32Column =
    (column, needle) match
      case (texts: DictUtf8Column, parts: DictUtf8Column) =>
        val values = new Array[Int](count)
        val present = new Array[Boolean](count)
        var row = 0
        while row < count do
          if texts.isValid(row) && parts.isValid(row) then
            present(row) = true
            values(row) = TextRule.position(
              texts.texts(texts.codes(row)),
              parts.texts(parts.codes(row)),
            )
          row += 1
        Int32Column.of(values, Validity.pack(count, at => present(at)), count)
      case (other, _) =>
        throw ScarletFailure.unsupported(s"position of ${other.logicalType} is not supported")

  def replace(column: Column, from: Column, to: Column, count: Int): DictUtf8Column =
    (column, from, to) match
      case (texts: DictUtf8Column, search: DictUtf8Column, put: DictUtf8Column) =>
        TextRows.of(count) { rows =>
          // The result of one (entry, search, put) triple is made once and reused by
          // every row with that triple; literal `from`/`to` have one entry each, so the
          // cache is one result per entry. Too many triples fall back to per row.
          val space =
            texts.texts.length.toLong * search.texts.length.toLong * put.texts.length.toLong
          val known =
            if space <= math.max(4096L, count.toLong) then new Array[Int](space.toInt)
            else Array.emptyIntArray
          var row = 0
          while row < count do
            if texts.isValid(row) && search.isValid(row) && put.isValid(row) then
              val entry = texts.codes(row)
              val fromCode = search.codes(row)
              val toCode = put.codes(row)
              if known.length == 0 then
                val _ = rows.add(
                  row,
                  TextRule.replace(texts.texts(entry), search.texts(fromCode), put.texts(toCode)),
                )
              else
                val at =
                  (entry.toLong * search.texts.length.toLong + fromCode) * put.texts.length.toLong + toCode
                val found = known(at.toInt)
                if found == 0 then
                  known(at.toInt) = rows.add(
                    row,
                    TextRule.replace(texts.texts(entry), search.texts(fromCode), put.texts(toCode)),
                  ) + 1
                else
                  val _ = rows.put(row, found - 1)
            row += 1
        }
      case (other, _, _) =>
        throw ScarletFailure.unsupported(s"replace of ${other.logicalType} is not supported")

  def translate(column: Column, from: Column, to: Column, count: Int): DictUtf8Column =
    (column, from, to) match
      case (texts: DictUtf8Column, search: DictUtf8Column, put: DictUtf8Column) =>
        TextRows.of(count) { rows =>
          var row = 0
          while row < count do
            if texts.isValid(row) && search.isValid(row) && put.isValid(row) then
              val _ = rows.add(
                row,
                TextRule.translate(
                  texts.texts(texts.codes(row)),
                  search.texts(search.codes(row)),
                  put.texts(put.codes(row)),
                ),
              )
            row += 1
        }
      case (other, _, _) =>
        throw ScarletFailure.unsupported(s"translate of ${other.logicalType} is not supported")

  def ascii(column: Column, count: Int): Int32Column = column match
    case texts: DictUtf8Column =>
      val values = new Array[Int](count)
      val present = new Array[Boolean](count)
      var row = 0
      while row < count do
        if texts.isValid(row) then
          present(row) = true
          values(row) = TextRule.ascii(texts.texts(texts.codes(row)))
        row += 1
      Int32Column.of(values, Validity.pack(count, at => present(at)), count)
    case other =>
      throw ScarletFailure.unsupported(s"ascii of ${other.logicalType} is not supported")

  def chr(column: Column, count: Int): DictUtf8Column = column match
    case units: Int32Column =>
      TextRows.of(count) { rows =>
        var row = 0
        while row < count do
          if units.isValid(row) then
            val _ = rows.add(row, TextRule.chr(units.values(row)))
          row += 1
      }
    case other =>
      throw ScarletFailure.unsupported(s"chr of ${other.logicalType} is not supported")

  def splitPart(column: Column, delim: Column, counts: Column, count: Int): DictUtf8Column =
    (column, delim, counts) match
      case (texts: DictUtf8Column, sep: DictUtf8Column, units: Int32Column) =>
        splitAt(
          texts,
          sep,
          count,
          row => units.values(row).toLong,
          units.isValid,
          constantInt32(units, count),
        )
      case (texts: DictUtf8Column, sep: DictUtf8Column, units: Int64Column) =>
        splitAt(
          texts,
          sep,
          count,
          row => units.values(row),
          units.isValid,
          constantInt64(units, count),
        )
      case (_: DictUtf8Column, _: DictUtf8Column, other) =>
        throw ScarletFailure.unsupported(
          s"split_part count of ${other.logicalType} is not supported",
        )
      case (_: DictUtf8Column, other, _) =>
        throw ScarletFailure.unsupported(s"split_part of ${other.logicalType} is not supported")
      case (other, _, _) =>
        throw ScarletFailure.unsupported(s"split_part of ${other.logicalType} is not supported")

  private def constantInt32(units: Int32Column, count: Int): Option[Long] =
    var seen = false
    var value = 0L
    var same = true
    var row = 0
    while row < count && same do
      if units.isValid(row) then
        val at = units.values(row).toLong
        if !seen then
          seen = true
          value = at
        else if at != value then same = false
      row += 1
    if seen && same then Some(value) else None

  private def constantInt64(units: Int64Column, count: Int): Option[Long] =
    var seen = false
    var value = 0L
    var same = true
    var row = 0
    while row < count && same do
      if units.isValid(row) then
        val at = units.values(row)
        if !seen then
          seen = true
          value = at
        else if at != value then same = false
      row += 1
    if seen && same then Some(value) else None

  private def splitAt(
      texts: DictUtf8Column,
      sep: DictUtf8Column,
      count: Int,
      index: Int => Long,
      indexOn: Int => Boolean,
      constant: Option[Long],
  ): DictUtf8Column =
    (constant, sep.texts.length) match
      case (Some(at), 1) if texts.texts.length <= count =>
        splitDictionary(texts, sep, indexOn, count, at)
      case _ =>
        TextRows.of(count) { rows =>
          var row = 0
          while row < count do
            if texts.isValid(row) && sep.isValid(row) && indexOn(row) then
              val _ = rows.add(
                row,
                TextRule.splitPart(
                  texts.texts(texts.codes(row)),
                  sep.texts(sep.codes(row)),
                  index(row),
                ),
              )
            row += 1
        }

  /**
   * One split per source dictionary entry when the separator and index are the same for every row.
   */
  private def splitDictionary(
      texts: DictUtf8Column,
      sep: DictUtf8Column,
      indexOn: Int => Boolean,
      count: Int,
      index: Long,
  ): DictUtf8Column =
    val source = texts.texts
    val separator = sep.texts(0)
    TextRows.of(count) { rows =>
      val known = new Array[Int](source.length)
      var row = 0
      while row < count do
        if texts.isValid(row) && sep.isValid(row) && indexOn(row) then
          val code = texts.codes(row)
          val found = known(code)
          if found == 0 then
            known(code) = rows.add(row, TextRule.splitPart(source(code), separator, index)) + 1
          else
            val _ = rows.put(row, found - 1)
        row += 1
    }

  def repeat(column: Column, counts: Column, count: Int): DictUtf8Column =
    column match
      case texts: DictUtf8Column =>
        counts match
          case units: Int32Column =>
            cut(
              texts,
              count,
              row => TextRule.repeat(texts.texts(texts.codes(row)), units.values(row).toLong),
              units.isValid,
            )
          case units: Int64Column =>
            cut(
              texts,
              count,
              row => TextRule.repeat(texts.texts(texts.codes(row)), units.values(row)),
              units.isValid,
            )
          case other =>
            throw ScarletFailure.unsupported(
              s"repeat count of ${other.logicalType} is not supported",
            )
      case other =>
        throw ScarletFailure.unsupported(s"repeat of ${other.logicalType} is not supported")

  private def padTo(
      column: Column,
      width: Column,
      pad: Column,
      count: Int,
      name: String,
      take: (String, Int, String) => String,
  ): DictUtf8Column =
    (column, width, pad) match
      case (texts: DictUtf8Column, units: Int32Column, fill: DictUtf8Column) =>
        TextRows.of(count) { rows =>
          var row = 0
          while row < count do
            if texts.isValid(row) && units.isValid(row) && fill.isValid(row) then
              val _ = rows.add(
                row,
                take(
                  texts.texts(texts.codes(row)),
                  units.values(row),
                  fill.texts(fill.codes(row)),
                ),
              )
            row += 1
        }
      case (_: DictUtf8Column, _: Int32Column, other) =>
        throw ScarletFailure.unsupported(s"$name of ${other.logicalType} is not supported")
      case (_: DictUtf8Column, units, _) =>
        throw ScarletFailure.unsupported(s"$name count of ${units.logicalType} is not supported")
      case (other, _, _) =>
        throw ScarletFailure.unsupported(s"$name of ${other.logicalType} is not supported")

  private def affix(
      column: Column,
      pattern: Column,
      count: Int,
      name: String,
      test: (String, String) => Boolean,
  ): BoolColumn =
    (column, pattern) match
      case (texts: DictUtf8Column, parts: DictUtf8Column) =>
        val values = new Array[Byte](count)
        val present = new Array[Boolean](count)
        var row = 0
        while row < count do
          if texts.isValid(row) && parts.isValid(row) then
            present(row) = true
            if test(texts.texts(texts.codes(row)), parts.texts(parts.codes(row))) then
              values(row) = 1.toByte
          row += 1
        BoolColumn.of(values, Validity.pack(count, at => present(at)), count)
      case (other, _) =>
        throw ScarletFailure.unsupported(s"$name of ${other.logicalType} is not supported")

  /** Compares two entries by their bytes. Only a pattern needs them as strings. */
  private def holds(op: CompareOp, left: Texts, at: Int, right: Texts, code: Int): Boolean =
    op match
      case CompareOp.Eq => left.same(at, right, code)
      case CompareOp.Ne => !left.same(at, right, code)
      case CompareOp.Gt => left.compareTo(at, right, code) > 0
      case CompareOp.Ge => left.compareTo(at, right, code) >= 0
      case CompareOp.Lt => left.compareTo(at, right, code) < 0
      case CompareOp.Le => left.compareTo(at, right, code) <= 0
      case CompareOp.Like | CompareOp.Unlike => CompareOp.text(op, left(at), right(code))

  /** Both columns are strings. A null on either side stays null. `LIKE` uses `LikeMatch`. */
  def compare(
      leftText: DictUtf8Column,
      rightText: DictUtf8Column,
      op: CompareOp,
      count: Int,
  ): BoolColumn =
    val left = leftText.fitted(count)
    val right = rightText.fitted(count)
    val values = new Array[Byte](count)
    val leftWhole = Validity.livePresent(left.validity, left.length)
    val rightWhole = Validity.livePresent(right.validity, right.length)
    val bothWhole = leftWhole && rightWhole
    val words = if bothWhole then Array.emptyLongArray else Validity.allocate(count)
    val leftWords = left.validity.words
    val rightWords = right.validity.words
    val leftCodes = left.codes
    val rightCodes = right.codes
    val leftDict = left.texts
    val rightDict = right.texts
    val rightSize = rightDict.length
    val product = leftDict.length.toLong * rightSize.toLong
    var row = 0
    if rightWhole && rightSize == 1 then
      val table = new Array[Byte](leftDict.length)
      var code = 0
      while code < leftDict.length do
        if holds(op, leftDict, code, rightDict, 0) then table(code) = 1.toByte
        code += 1
      if leftWhole then
        while row < count do
          values(row) = table(leftCodes(row))
          row += 1
      else
        var word = 0L
        while row < count do
          if Validity.isSet(leftWords, row) then
            values(row) = table(leftCodes(row))
            word |= 1L << (row & 63)
          if (row & 63) == 63 then
            words(row >>> 6) = word
            word = 0L
          row += 1
        if (count & 63) != 0 then words(count >>> 6) = word
    else if leftWhole && leftDict.length == 1 then
      val table = new Array[Byte](rightSize)
      var code = 0
      while code < rightSize do
        if holds(op, leftDict, 0, rightDict, code) then table(code) = 1.toByte
        code += 1
      if rightWhole then
        while row < count do
          values(row) = table(rightCodes(row))
          row += 1
      else
        var word = 0L
        while row < count do
          if Validity.isSet(rightWords, row) then
            values(row) = table(rightCodes(row))
            word |= 1L << (row & 63)
          if (row & 63) == 63 then
            words(row >>> 6) = word
            word = 0L
          row += 1
        if (count & 63) != 0 then words(count >>> 6) = word
    else if product > 0L && product <= 4096L then
      val matches = new Array[Byte](product.toInt)
      var leftCode = 0
      while leftCode < leftDict.length do
        var rightCode = 0
        while rightCode < rightSize do
          if holds(op, leftDict, leftCode, rightDict, rightCode) then
            matches(leftCode * rightSize + rightCode) = 1.toByte
          rightCode += 1
        leftCode += 1
      if bothWhole then
        while row < count do
          values(row) = matches(leftCodes(row) * rightSize + rightCodes(row))
          row += 1
      else
        var word = 0L
        while row < count do
          if (leftWhole || Validity.isSet(leftWords, row)) &&
            (rightWhole || Validity.isSet(rightWords, row))
          then
            values(row) = matches(leftCodes(row) * rightSize + rightCodes(row))
            word |= 1L << (row & 63)
          if (row & 63) == 63 then
            words(row >>> 6) = word
            word = 0L
          row += 1
        if (count & 63) != 0 then words(count >>> 6) = word
    else if bothWhole then
      while row < count do
        if holds(op, leftDict, leftCodes(row), rightDict, rightCodes(row))
        then values(row) = 1.toByte
        row += 1
    else
      var word = 0L
      while row < count do
        if (leftWhole || Validity.isSet(leftWords, row)) &&
          (rightWhole || Validity.isSet(rightWords, row))
        then
          word |= 1L << (row & 63)
          if holds(op, leftDict, leftCodes(row), rightDict, rightCodes(row))
          then values(row) = 1.toByte
        if (row & 63) == 63 then
          words(row >>> 6) = word
          word = 0L
        row += 1
      if (count & 63) != 0 then words(count >>> 6) = word
    val validity =
      if bothWhole then Validity.prefixValid(count, count)
      else Validity.fromWords(words, count)
    BoolColumn.of(values, validity, count)

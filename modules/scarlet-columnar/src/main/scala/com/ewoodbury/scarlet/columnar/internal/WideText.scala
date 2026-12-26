package com.ewoodbury.scarlet.columnar.internal

import java.util.Arrays

import com.ewoodbury.scarlet.core.internal.{CompareOp, HostText, TextRule, TextTrim}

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
      val dictionary = texts.dictionary
      val codes = texts.codes
      val allPresent = dense(texts, count)
      // A dictionary no larger than the batch is measured once. A wider dictionary is measured
      // per live row, so an unused entry is not measured. Presence is the input bitmap: a dense
      // prefix is all-valid, and any other prefix is copied instead of packed again.
      if dictionary.length <= count then
        val lengths = new Array[Int](dictionary.length)
        var code = 0
        while code < dictionary.length do
          lengths(code) = TextRule.length(dictionary(code))
          code += 1
        writeLengths(texts, codes, lengths, values, count, allPresent)
      else writeRowLengths(texts, dictionary, codes, values, count, allPresent)
      Int32Column.of(values, presence(texts, count, allPresent), count)
    case other =>
      throw new IllegalArgumentException(s"length of ${other.logicalType} is not supported")

  def slice(column: Column, start: Int, units: Int, count: Int): DictUtf8Column = column match
    case texts: DictUtf8Column =>
      val values = new Array[Option[String]](count)
      var row = 0
      while row < count do
        values(row) =
          if texts.isValid(row) then
            Some(TextRule.slice(texts.dictionary(texts.codes(row)), start, units))
          else None
        row += 1
      DictUtf8Column.fromNullable(values.toSeq)
    case other =>
      throw new IllegalArgumentException(s"substring of ${other.logicalType} is not supported")

  def host(column: Column, count: Int): DictUtf8Column = column match
    case texts: DictUtf8Column =>
      val dictionary = texts.dictionary
      val codes = texts.codes
      if dictionary.length <= count then hostDictionary(texts, dictionary, codes, count)
      else hostRows(texts, dictionary, codes, count)
    case other =>
      throw new IllegalArgumentException(s"replace of ${other.logicalType} is not supported")

  def upper(column: Column, count: Int): DictUtf8Column =
    transform(column, count, "upper", TextRule.upper)

  def lower(column: Column, count: Int): DictUtf8Column =
    transform(column, count, "lower", TextRule.lower)

  def reverse(column: Column, count: Int): DictUtf8Column =
    transform(column, count, "reverse", TextRule.reverse)

  def lpad(column: Column, width: Column, pad: Column, count: Int): DictUtf8Column =
    padTo(column, width, pad, count, "lpad", TextRule.lpad)

  def rpad(column: Column, width: Column, pad: Column, count: Int): DictUtf8Column =
    padTo(column, width, pad, count, "rpad", TextRule.rpad)

  def trim(column: Column, end: TextTrim, count: Int): DictUtf8Column =
    transform(column, count, "trim", text => TextRule.trim(text, end))

  def trim(column: Column, chars: Column, end: TextTrim, count: Int): DictUtf8Column =
    (column, chars) match
      case (texts: DictUtf8Column, cuts: DictUtf8Column) =>
        val values = new Array[Option[String]](count)
        var row = 0
        while row < count do
          values(row) =
            if texts.isValid(row) && cuts.isValid(row) then
              Some(
                TextRule.trim(
                  texts.dictionary(texts.codes(row)),
                  end,
                  cuts.dictionary(cuts.codes(row)),
                ),
              )
            else None
          row += 1
        DictUtf8Column.fromNullable(values.toSeq)
      case (other, _) =>
        throw new IllegalArgumentException(s"trim of ${other.logicalType} is not supported")

  def left(column: Column, counts: Column, count: Int): DictUtf8Column =
    end(column, counts, count, "left", TextRule.left)

  def right(column: Column, counts: Column, count: Int): DictUtf8Column =
    end(column, counts, count, "right", TextRule.right)

  def concat(left: Column, right: Column, skipNull: Boolean, count: Int): DictUtf8Column =
    (left, right) match
      case (leftText: DictUtf8Column, rightText: DictUtf8Column) =>
        val values = new Array[Option[String]](count)
        var row = 0
        while row < count do
          val leftOn = leftText.isValid(row)
          val rightOn = rightText.isValid(row)
          values(row) =
            if leftOn && rightOn then
              Some(
                TextRule.concat(
                  leftText.dictionary(leftText.codes(row)),
                  rightText.dictionary(rightText.codes(row)),
                ),
              )
            else if skipNull && leftOn then Some(leftText.dictionary(leftText.codes(row)))
            else if skipNull && rightOn then Some(rightText.dictionary(rightText.codes(row)))
            else if skipNull then Some("")
            else None
          row += 1
        DictUtf8Column.fromNullable(values.toSeq)
      case (other, _) =>
        throw new IllegalArgumentException(s"concat of ${other.logicalType} is not supported")

  def concatWs(sep: Column, parts: Vector[Column], count: Int): DictUtf8Column =
    (sep, utf8Parts(parts, Vector.empty)) match
      case (sepText: DictUtf8Column, Right(texts)) =>
        val values = new Array[Option[String]](count)
        var row = 0
        while row < count do
          values(row) =
            if !sepText.isValid(row) then None
            else
              val present = texts.flatMap { text =>
                if text.isValid(row) then Some(text.dictionary(text.codes(row))) else None
              }
              Some(TextRule.concatWs(sepText.dictionary(sepText.codes(row)), present))
          row += 1
        DictUtf8Column.fromNullable(values.toSeq)
      case (other, Left(bad)) =>
        val kind =
          if other.isInstanceOf[DictUtf8Column] then bad.logicalType else other.logicalType
        throw new IllegalArgumentException(s"concat_ws of $kind is not supported")
      case (other, _) =>
        throw new IllegalArgumentException(s"concat_ws of ${other.logicalType} is not supported")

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
      dictionary: Array[String],
      codes: Array[Int],
      values: Array[Int],
      count: Int,
      allPresent: Boolean,
  ): Unit =
    var row = 0
    if allPresent then
      while row < count do
        values(row) = TextRule.length(dictionary(codes(row)))
        row += 1
    else
      val words = presentWords(texts, count)
      while row < count do
        if Validity.isSet(words, row) then values(row) = TextRule.length(dictionary(codes(row)))
        row += 1

  private def hostDictionary(
      texts: DictUtf8Column,
      dictionary: Array[String],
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
      dictionary: Array[String],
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
      dictionary: Array[String],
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
              row => take(texts.dictionary(texts.codes(row)), units.values(row)),
              units.isValid,
            )
          case units: Int64Column =>
            cut(
              texts,
              count,
              row => take(texts.dictionary(texts.codes(row)), unitsOf(units.values(row))),
              units.isValid,
            )
          case other =>
            throw new IllegalArgumentException(
              s"$name count of ${other.logicalType} is not supported",
            )
      case other =>
        throw new IllegalArgumentException(s"$name of ${other.logicalType} is not supported")

  private def cut(
      texts: DictUtf8Column,
      count: Int,
      takeAt: Int => String,
      countOn: Int => Boolean,
  ): DictUtf8Column =
    val values = new Array[Option[String]](count)
    var row = 0
    while row < count do
      values(row) =
        if texts.isValid(row) && countOn(row) then Some(takeAt(row))
        else None
      row += 1
    DictUtf8Column.fromNullable(values.toSeq)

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
      val values = new Array[Option[String]](count)
      var row = 0
      while row < count do
        values(row) =
          if texts.isValid(row) then Some(map(texts.dictionary(texts.codes(row))))
          else None
        row += 1
      DictUtf8Column.fromNullable(values.toSeq)
    case other =>
      throw new IllegalArgumentException(s"$name of ${other.logicalType} is not supported")

  def startsWith(column: Column, prefix: Column, count: Int): BoolColumn =
    affix(column, prefix, count, "starts_with", TextRule.startsWith)

  def endsWith(column: Column, suffix: Column, count: Int): BoolColumn =
    affix(column, suffix, count, "ends_with", TextRule.endsWith)

  def contains(column: Column, needle: Column, count: Int): BoolColumn =
    affix(column, needle, count, "contains", TextRule.contains)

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
              texts.dictionary(texts.codes(row)),
              parts.dictionary(parts.codes(row)),
            )
          row += 1
        Int32Column.of(values, Validity.pack(count, at => present(at)), count)
      case (other, _) =>
        throw new IllegalArgumentException(s"position of ${other.logicalType} is not supported")

  def replace(column: Column, from: Column, to: Column, count: Int): DictUtf8Column =
    (column, from, to) match
      case (texts: DictUtf8Column, search: DictUtf8Column, put: DictUtf8Column) =>
        val values = new Array[Option[String]](count)
        var row = 0
        while row < count do
          values(row) =
            if texts.isValid(row) && search.isValid(row) && put.isValid(row) then
              Some(
                TextRule.replace(
                  texts.dictionary(texts.codes(row)),
                  search.dictionary(search.codes(row)),
                  put.dictionary(put.codes(row)),
                ),
              )
            else None
          row += 1
        DictUtf8Column.fromNullable(values.toSeq)
      case (other, _, _) =>
        throw new IllegalArgumentException(s"replace of ${other.logicalType} is not supported")

  def translate(column: Column, from: Column, to: Column, count: Int): DictUtf8Column =
    (column, from, to) match
      case (texts: DictUtf8Column, search: DictUtf8Column, put: DictUtf8Column) =>
        val values = new Array[Option[String]](count)
        var row = 0
        while row < count do
          values(row) =
            if texts.isValid(row) && search.isValid(row) && put.isValid(row) then
              Some(
                TextRule.translate(
                  texts.dictionary(texts.codes(row)),
                  search.dictionary(search.codes(row)),
                  put.dictionary(put.codes(row)),
                ),
              )
            else None
          row += 1
        DictUtf8Column.fromNullable(values.toSeq)
      case (other, _, _) =>
        throw new IllegalArgumentException(s"translate of ${other.logicalType} is not supported")

  def ascii(column: Column, count: Int): Int32Column = column match
    case texts: DictUtf8Column =>
      val values = new Array[Int](count)
      val present = new Array[Boolean](count)
      var row = 0
      while row < count do
        if texts.isValid(row) then
          present(row) = true
          values(row) = TextRule.ascii(texts.dictionary(texts.codes(row)))
        row += 1
      Int32Column.of(values, Validity.pack(count, at => present(at)), count)
    case other =>
      throw new IllegalArgumentException(s"ascii of ${other.logicalType} is not supported")

  def chr(column: Column, count: Int): DictUtf8Column = column match
    case units: Int32Column =>
      val values = new Array[Option[String]](count)
      var row = 0
      while row < count do
        values(row) = if units.isValid(row) then Some(TextRule.chr(units.values(row))) else None
        row += 1
      DictUtf8Column.fromNullable(values.toSeq)
    case other =>
      throw new IllegalArgumentException(s"chr of ${other.logicalType} is not supported")

  def splitPart(column: Column, delim: Column, counts: Column, count: Int): DictUtf8Column =
    (column, delim, counts) match
      case (texts: DictUtf8Column, sep: DictUtf8Column, units: Int32Column) =>
        splitAt(texts, sep, count, row => units.values(row).toLong, units.isValid)
      case (texts: DictUtf8Column, sep: DictUtf8Column, units: Int64Column) =>
        splitAt(texts, sep, count, row => units.values(row), units.isValid)
      case (_: DictUtf8Column, _: DictUtf8Column, other) =>
        throw new IllegalArgumentException(
          s"split_part count of ${other.logicalType} is not supported",
        )
      case (_: DictUtf8Column, other, _) =>
        throw new IllegalArgumentException(s"split_part of ${other.logicalType} is not supported")
      case (other, _, _) =>
        throw new IllegalArgumentException(s"split_part of ${other.logicalType} is not supported")

  private def splitAt(
      texts: DictUtf8Column,
      sep: DictUtf8Column,
      count: Int,
      index: Int => Long,
      indexOn: Int => Boolean,
  ): DictUtf8Column =
    val values = new Array[Option[String]](count)
    var row = 0
    while row < count do
      values(row) =
        if texts.isValid(row) && sep.isValid(row) && indexOn(row) then
          Some(
            TextRule.splitPart(
              texts.dictionary(texts.codes(row)),
              sep.dictionary(sep.codes(row)),
              index(row),
            ),
          )
        else None
      row += 1
    DictUtf8Column.fromNullable(values.toSeq)

  def repeat(column: Column, counts: Column, count: Int): DictUtf8Column =
    column match
      case texts: DictUtf8Column =>
        counts match
          case units: Int32Column =>
            cut(
              texts,
              count,
              row => TextRule.repeat(texts.dictionary(texts.codes(row)), units.values(row).toLong),
              units.isValid,
            )
          case units: Int64Column =>
            cut(
              texts,
              count,
              row => TextRule.repeat(texts.dictionary(texts.codes(row)), units.values(row)),
              units.isValid,
            )
          case other =>
            throw new IllegalArgumentException(
              s"repeat count of ${other.logicalType} is not supported",
            )
      case other =>
        throw new IllegalArgumentException(s"repeat of ${other.logicalType} is not supported")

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
        val values = new Array[Option[String]](count)
        var row = 0
        while row < count do
          values(row) =
            if texts.isValid(row) && units.isValid(row) && fill.isValid(row) then
              Some(
                take(
                  texts.dictionary(texts.codes(row)),
                  units.values(row),
                  fill.dictionary(fill.codes(row)),
                ),
              )
            else None
          row += 1
        DictUtf8Column.fromNullable(values.toSeq)
      case (_: DictUtf8Column, _: Int32Column, other) =>
        throw new IllegalArgumentException(s"$name of ${other.logicalType} is not supported")
      case (_: DictUtf8Column, units, _) =>
        throw new IllegalArgumentException(s"$name count of ${units.logicalType} is not supported")
      case (other, _, _) =>
        throw new IllegalArgumentException(s"$name of ${other.logicalType} is not supported")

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
            if test(texts.dictionary(texts.codes(row)), parts.dictionary(parts.codes(row))) then
              values(row) = 1.toByte
          row += 1
        BoolColumn.of(values, Validity.pack(count, at => present(at)), count)
      case (other, _) =>
        throw new IllegalArgumentException(s"$name of ${other.logicalType} is not supported")

  /** Both columns are strings. A null on either side stays null. `LIKE` uses `LikeMatch`. */
  def compare(
      left: DictUtf8Column,
      right: DictUtf8Column,
      op: CompareOp,
      count: Int,
  ): BoolColumn =
    val values = new Array[Byte](count)
    val leftWhole = Validity.livePresent(left.validity, left.length)
    val rightWhole = Validity.livePresent(right.validity, right.length)
    val bothWhole = leftWhole && rightWhole
    val words = if bothWhole then Array.emptyLongArray else Validity.allocate(count)
    val leftWords = left.validity.words
    val rightWords = right.validity.words
    val leftCodes = left.codes
    val rightCodes = right.codes
    val leftDict = left.dictionary
    val rightDict = right.dictionary
    val rightSize = rightDict.length
    val product = leftDict.length.toLong * rightSize.toLong
    var row = 0
    if rightWhole && rightSize == 1 then
      val constant = rightDict(0)
      val table = new Array[Byte](leftDict.length)
      var code = 0
      while code < leftDict.length do
        if CompareOp.text(op, leftDict(code), constant) then table(code) = 1.toByte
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
      val constant = leftDict(0)
      val table = new Array[Byte](rightSize)
      var code = 0
      while code < rightSize do
        if CompareOp.text(op, constant, rightDict(code)) then table(code) = 1.toByte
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
          if CompareOp.text(op, leftDict(leftCode), rightDict(rightCode)) then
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
    else if op == CompareOp.Like || op == CompareOp.Unlike then
      if bothWhole then
        while row < count do
          if CompareOp.text(op, leftDict(leftCodes(row)), rightDict(rightCodes(row))) then
            values(row) = 1.toByte
          row += 1
      else
        var word = 0L
        while row < count do
          if (leftWhole || Validity.isSet(leftWords, row)) &&
            (rightWhole || Validity.isSet(rightWords, row))
          then
            word |= 1L << (row & 63)
            if CompareOp.text(op, leftDict(leftCodes(row)), rightDict(rightCodes(row))) then
              values(row) = 1.toByte
          if (row & 63) == 63 then
            words(row >>> 6) = word
            word = 0L
          row += 1
        if (count & 63) != 0 then words(count >>> 6) = word
    else
      // Large dictionaries: resolve once per distinct string, then compare ints per row.
      // Ordered ops rank the distinct strings by TextRule.compare; Eq/Ne map each right code
      // onto the left dictionary code of the same string, or -1 when there is none.
      val leftRank = new Array[Int](leftDict.length)
      val rightRank = new Array[Int](rightSize)
      val rightMapped = new Array[Int](rightSize)
      if op == CompareOp.Eq || op == CompareOp.Ne then
        val byString = new java.util.HashMap[String, Int](leftDict.length * 2)
        var code = 0
        while code < leftDict.length do
          byString.put(leftDict(code), code)
          code += 1
        var rightCode = 0
        while rightCode < rightSize do
          rightMapped(rightCode) = byString.getOrDefault(rightDict(rightCode), -1)
          rightCode += 1
      else
        val seen = new java.util.HashSet[String](leftDict.length + rightSize)
        val distinct = new java.util.ArrayList[String](leftDict.length + rightSize)
        var entry = 0
        while entry < leftDict.length do
          if seen.add(leftDict(entry)) then { val _ = distinct.add(leftDict(entry)) }
          entry += 1
        var other = 0
        while other < rightSize do
          if seen.add(rightDict(other)) then { val _ = distinct.add(rightDict(other)) }
          other += 1
        val sorted = distinct.toArray(new Array[String](0))
        java.util.Arrays.sort(sorted, (a: String, b: String) => TextRule.compare(a, b))
        val rankOf = new java.util.HashMap[String, Int](sorted.length * 2)
        var rank = 0
        while rank < sorted.length do
          rankOf.put(sorted(rank), rank)
          rank += 1
        var code = 0
        while code < leftDict.length do
          leftRank(code) = rankOf.getOrDefault(leftDict(code), -1)
          code += 1
        var rightCode = 0
        while rightCode < rightSize do
          rightRank(rightCode) = rankOf.getOrDefault(rightDict(rightCode), -1)
          rightCode += 1
      if bothWhole then
        while row < count do
          val keep =
            if op == CompareOp.Eq then rightMapped(rightCodes(row)) == leftCodes(row)
            else if op == CompareOp.Ne then rightMapped(rightCodes(row)) != leftCodes(row)
            else
              CompareOp.signed(
                op,
                Integer.compare(leftRank(leftCodes(row)), rightRank(rightCodes(row))),
              )
          if keep then values(row) = 1.toByte
          row += 1
      else
        var word = 0L
        while row < count do
          if (leftWhole || Validity.isSet(leftWords, row)) &&
            (rightWhole || Validity.isSet(rightWords, row))
          then
            word |= 1L << (row & 63)
            val keep =
              if op == CompareOp.Eq then rightMapped(rightCodes(row)) == leftCodes(row)
              else if op == CompareOp.Ne then rightMapped(rightCodes(row)) != leftCodes(row)
              else
                CompareOp.signed(
                  op,
                  Integer.compare(leftRank(leftCodes(row)), rightRank(rightCodes(row))),
                )
            if keep then values(row) = 1.toByte
          if (row & 63) == 63 then
            words(row >>> 6) = word
            word = 0L
          row += 1
        if (count & 63) != 0 then words(count >>> 6) = word
    val validity =
      if bothWhole then Validity.prefixValid(count, count)
      else Validity.fromWords(words, count)
    BoolColumn.of(values, validity, count)

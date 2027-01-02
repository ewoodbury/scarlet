package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * Casts between lists and text, and between list element types.
 *
 * A list renders as `[a, b]`. A string element is quoted with `'...'` when it is empty, equals
 * `NULL` in any case, has leading or trailing whitespace, or holds a bracket, brace, parenthesis,
 * comma, colon, equals sign, quote, or backslash. Inside quotes a backslash and a single quote are
 * backslash-escaped. A nested list renders with the same rules. A null list is null; a null
 * element is `NULL`.
 *
 * Text to list parses bracketed lists. Whitespace around items is dropped; quotes (`'` or `"`)
 * delimit text inside an item and a backslash inside quotes escapes the next character. An
 * unquoted `NULL` in any case is null; `"NULL"` is the string `NULL`. Brackets inside an unquoted
 * item stay when balanced. A syntax error refuses the cast; a `TRY_CAST` gives null. With
 * `TRY_CAST` a value that does not convert gives a null element, as DuckDB does.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Var",
    "org.wartremover.warts.Null",
    "org.wartremover.warts.SeqApply",
    "org.wartremover.warts.MutableDataStructures",
  ),
)
private[scarlet] object WideListCast:

  private sealed trait Node
  private case object NullNode extends Node
  private final case class TextNode(text: String) extends Node
  private final case class ListNode(items: Vector[Node], raw: String) extends Node

  private final class Parser(text: String):
    private var at = 0

    def parse(): Node =
      skipSpace()
      if at >= text.length || text.charAt(at) != '[' then fail()
      val node = parseList()
      skipSpace()
      if at != text.length then fail()
      node

    private def fail(): Nothing =
      throw ScarletFailure.user(s"Type VARCHAR with value '$text' can't be cast to a list")

    private def skipSpace(): Unit =
      while at < text.length && Character.isWhitespace(text.charAt(at)) do at += 1

    private def parseList(): ListNode =
      val start = at
      at += 1
      skipSpace()
      if at < text.length && text.charAt(at) == ']' then
        at += 1
        ListNode(Vector.empty, text.substring(start, at))
      else
        val items = Vector.newBuilder[Node]
        var more = true
        while more do
          skipSpace()
          items += parseItem()
          skipSpace()
          if at >= text.length then fail()
          text.charAt(at) match
            case ',' => at += 1
            case ']' =>
              at += 1
              more = false
            case _ => fail()
        ListNode(items.result(), text.substring(start, at))

    private def parseItem(): Node =
      if at < text.length && text.charAt(at) == '[' then parseList()
      else if at >= text.length then fail()
      else
        val c = text.charAt(at)
        if c == ',' || c == ']' then TextNode("")
        else scanToken()

    private def scanToken(): Node =
      val out = new StringBuilder
      var quote = 0.toChar
      var hadQuote = false
      var brackets = 0
      var pending = 0
      def flush(): Unit =
        var step = 0
        while step < pending do
          out.append(' ')
          step += 1
        pending = 0
      var scanning = true
      while scanning do
        if at >= text.length then
          if quote != 0.toChar then fail()
          scanning = false
        else
          val c = text.charAt(at)
          if quote != 0.toChar then
            if c == quote then
              quote = 0.toChar
              at += 1
            else if c == '\\' then
              if at + 1 >= text.length then fail()
              out.append(text.charAt(at + 1))
              at += 2
            else
              out.append(c)
              at += 1
          else
            c match
              case ',' | ']' if brackets == 0 => scanning = false
              case ',' =>
                flush()
                out.append(c)
                at += 1
              case ']' =>
                flush()
                out.append(c)
                brackets -= 1
                at += 1
              case '[' =>
                flush()
                out.append(c)
                brackets += 1
                at += 1
              case '"' | '\'' =>
                flush()
                quote = c
                hadQuote = true
                at += 1
              case '\\' =>
                if at + 1 < text.length &&
                  (text.charAt(at + 1) == '\'' || text.charAt(at + 1) == '"')
                then
                  flush()
                  out.append(text.charAt(at + 1))
                  at += 2
                else
                  flush()
                  out.append('\\')
                  at += 1
              case w if Character.isWhitespace(w) =>
                pending += 1
                at += 1
              case other =>
                flush()
                out.append(other)
                at += 1
      if brackets != 0 then fail()
      val value = out.toString
      if !hadQuote && value.equalsIgnoreCase("NULL") then NullNode else TextNode(value)

  private def parseNode(text: String): Node = new Parser(text).parse()

  /** Converts one parsed node to a cell of `kind`. In `tryCast` mode a bad scalar is null. */
  private def convert(node: Node, kind: ColumnKind, tryCast: Boolean): Cell =
    node match
      case NullNode => Cell.Null
      case TextNode(text) =>
        kind match
          case ColumnKind.Utf8 => Cell.Utf8(text)
          case _: ColumnKind.List =>
            if tryCast then Cell.Null else refuse(text, kind)
          case _ => scalar(text, kind, tryCast)
      case ListNode(items, raw) =>
        kind match
          case ColumnKind.Utf8 => Cell.Utf8(raw)
          case list: ColumnKind.List =>
            Cell.List(items.map(item => convert(item, list.element, tryCast)))
          case _ =>
            if tryCast then Cell.Null else refuse(raw, kind)

  private def refuse(text: String, kind: ColumnKind): Nothing =
    throw ScarletFailure.user(
      s"Type VARCHAR with value '$text' can't be cast to the destination type ${kind.label}",
    )

  private def scalar(text: String, kind: ColumnKind, tryCast: Boolean): Cell =
    try convertScalar(text, kind)
    catch
      case _: IllegalArgumentException | _: ArithmeticException =>
        if tryCast then Cell.Null
        else throw ScarletFailure.user(s"Could not convert string '$text' to ${kind.label}")

  private def convertScalar(text: String, kind: ColumnKind): Cell =
    val trimmed = text.trim
    kind match
      case ColumnKind.Int32 => Cell.Int32(WideTryCastSources.intOf(text))
      case ColumnKind.Int64 => Cell.Int64(WideTryCastSources.longOf(text))
      case ColumnKind.Float32 => Cell.Float32(WideTryCastSources.floatOf(text))
      case ColumnKind.Float64 => Cell.Float64(WideTryCastSources.doubleOf(text))
      case ColumnKind.Bool =>
        Cell.Bool(
          BoolText.parse(trimmed).getOrElse(throw ScarletFailure.user(s"$text is not a BOOLEAN")),
        )
      case ColumnKind.Decimal(precision, scale) =>
        val exact = new java.math.BigDecimal(WideNumberText.dropUnderscores(trimmed))
        Cell.Decimal(precision, scale, WideTryCastSources.scaled(exact, precision, scale))
      case ColumnKind.Date =>
        Cell.Date(
          DateRule
            .parseDateText(trimmed)
            .getOrElse(throw ScarletFailure.user(s"$text is not a DATE")),
        )
      case ColumnKind.Timestamp =>
        Cell.Timestamp(
          DateRule
            .parseMicros(trimmed)
            .orElse(DateRule.parseDay(trimmed).map(_.toLong * 86_400_000_000L))
            .getOrElse(throw ScarletFailure.user(s"$text is not a TIMESTAMP")),
        )
      case ColumnKind.Time =>
        Cell.Time(
          DateRule.parseTime(trimmed).getOrElse(throw ScarletFailure.user(s"$text is not a TIME")),
        )
      case ColumnKind.Uuid =>
        val (msb, lsb) = UuidRule.parse(trimmed)
        Cell.Uuid(msb, lsb)
      case other => throw ScarletFailure.unsupported(s"cannot cast text to $other")

  /** A text column parsed into `target`. Syntax failures null the whole row in `tryCast`. */
  def fromText(
      texts: DictUtf8Column,
      target: ColumnKind.List,
      tryCast: Boolean,
      length: Int,
  ): Column =
    if length == 0 then NestedColumn.absent(target, Validity.allValid(0), 0)
    else
      val cells = new Array[Cell](length)
      var row = 0
      while row < length do
        if texts.isValid(row) then
          val text = texts.texts(texts.codes(row))
          val parsed =
            try Some(parseNode(text))
            catch
              case error: IllegalArgumentException =>
                if tryCast then None else throw error
          cells(row) = parsed match
            case None => Cell.Null
            case Some(node) => convert(node, target, tryCast)
        else cells(row) = Cell.Null
        row += 1
      val input = WideInput.ofCells(ColumnField("list", target), cells.toVector)
      val encoded = WideBatch.encode(WideColumns(Vector(input)))
      encoded.columns.headOption.getOrElse(
        throw new IllegalStateException("a parsed list built no column"),
      )

  /**
   * Element-wise cast of a list column. A `tryCast` turns a failed element into a null element.
   */
  def mapList(
      source: NestedColumn,
      target: ColumnKind.List,
      tryCast: Boolean,
      length: Int,
  ): Column =
    source.kind match
      case from: ColumnKind.List =>
        if from == target then source
        else
          val offsets = source.offsets
          val base = offsets(0)
          val total = offsets(length) - base
          val child0 = source.children(0)
          val child =
            if base == 0 && child0.length == total then child0
            else ColumnBatches.childSlice(child0, base, total)
          val cast =
            if from.element == target.element then child
            else if tryCast then WideTryCast.tryCast(child, target.element, total)
            else WideCast.cast(child, target.element, total)
          val normalized = new Array[Int](length + 1)
          var row = 0
          while row <= length do
            normalized(row) = offsets(row) - base
            row += 1
          NestedColumn.repeated(target, normalized, Vector(cast), source.validity, length)
      case other =>
        throw ScarletFailure.unsupported(s"cannot cast ${other.label} to ${target.label}")

  /** Renders a list column as text with DuckDB's `[...]` spelling. */
  def toText(source: NestedColumn, length: Int): Column =
    val values = new Array[String](length)
    var row = 0
    while row < length do
      if source.isValid(row) then
        val out = new StringBuilder
        renderNested(source, row, out)
        values(row) = out.toString
      row += 1
    DictUtf8Column.fromIterable(values)

  private def renderNested(column: NestedColumn, row: Int, out: StringBuilder): Unit =
    column.kind match
      case list: ColumnKind.List =>
        out.append('[')
        val from = column.offsets(row)
        val until = column.offsets(row + 1)
        val child = column.children(0)
        var at = from
        while at < until do
          if at > from then out.append(", ")
          renderValue(child, at, list.element, out)
          at += 1
        out.append(']')
      case other => throw ScarletFailure.unsupported(s"cannot render ${other.label} as text")

  private def renderValue(
      column: Column,
      row: Int,
      kind: ColumnKind,
      out: StringBuilder,
  ): Unit =
    if !column.isValid(row) then out.append("NULL")
    else
      (kind, column) match
        case (ColumnKind.Utf8, texts: DictUtf8Column) =>
          appendQuoted(texts.texts(texts.codes(row)), out)
        case (_: ColumnKind.List, nested: NestedColumn) =>
          renderNested(nested, row, out)
        case (struct: ColumnKind.Struct, nested: NestedColumn) =>
          renderStruct(struct, nested, row, out)
        case (ColumnKind.Map(_, _), nested: NestedColumn) =>
          renderMap(nested, row, out)
        case _ => out.append(WideCast.castText(column, row))

  private def renderStruct(
      kind: ColumnKind.Struct,
      column: NestedColumn,
      row: Int,
      out: StringBuilder,
  ): Unit =
    out.append('{')
    var place = 0
    while place < kind.fields.size do
      if place > 0 then out.append(", ")
      appendAlwaysQuoted(kind.fields(place).name, out)
      out.append(": ")
      renderValue(column.children(place), row, kind.fields(place).kind, out)
      place += 1
    out.append('}')

  private def renderMap(column: NestedColumn, row: Int, out: StringBuilder): Unit =
    out.append('{')
    val from = column.offsets(row)
    val until = column.offsets(row + 1)
    var at = from
    while at < until do
      if at > from then out.append(", ")
      val kind = column.kind match
        case map: ColumnKind.Map => map
        case other => throw ScarletFailure.unsupported(s"cannot render ${other.label} as text")
      renderValue(column.children(0), at, kind.key, out)
      out.append('=')
      renderValue(column.children(1), at, kind.value, out)
      at += 1
    out.append('}')

  private def appendAlwaysQuoted(value: String, out: StringBuilder): Unit =
    out.append('\'')
    var i = 0
    while i < value.length do
      val _ = value.charAt(i) match
        case '\\' => out.append('\\').append('\\')
        case '\'' => out.append('\\').append('\'')
        case other => out.append(other)
      i += 1
    out.append('\'')

  private def appendQuoted(value: String, out: StringBuilder): Unit =
    if needsQuote(value) then
      out.append('\'')
      var i = 0
      while i < value.length do
        val _ = value.charAt(i) match
          case '\\' =>
            out.append('\\').append('\\')
          case '\'' =>
            out.append('\\').append('\'')
          case other => out.append(other)
        i += 1
      out.append('\'')
    else out.append(value)

  private def needsQuote(value: String): Boolean =
    if value.isEmpty || value.equalsIgnoreCase("NULL") then true
    else if Character.isWhitespace(value.charAt(0)) ||
      Character.isWhitespace(value.charAt(value.length - 1))
    then true
    else
      var i = 0
      var found = false
      while i < value.length && !found do
        value.charAt(i) match
          case '"' | '\'' | '\\' | '[' | ']' | '{' | '}' | '(' | ')' | ',' | ':' | '=' =>
            found = true
          case _ => ()
        i += 1
      found

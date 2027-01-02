package com.ewoodbury.scarlet.execution

import java.nio.file.Path
import java.time.{LocalDate, LocalDateTime, ZoneOffset}
import java.util.Locale

import scala.util.Try

/**
 * Pure result-comparison rules for [[DuckDbProfile]].
 *
 * Cell equality is exact after normalization, except floating-point and decimal cells, which also
 * agree within a relative tolerance of `1e-9`. Integer literals, strings, booleans, dates,
 * timestamps, binary/UUID markers, and `null` keep exact equality, and NaN/Infinity only agree
 * with themselves. `tieLimit` validates an `ORDER BY ... LIMIT N` result whose cutoff order key is
 * tied: rows before the cutoff must agree as multisets, and every row at the cutoff must appear in
 * an authoritative tie-inclusive reference.
 */
private[execution] object ProfileCompare:

  private val Tolerance: BigDecimal = BigDecimal("1E-9")

  private def canBeDate(text: String): Boolean =
    text.length >= 8 && text.forall(ch => ch.isDigit || ch == '-' || ch == '+')

  private def canBeNumber(text: String): Boolean =
    val trimmed = text.trim
    trimmed.nonEmpty && trimmed.forall(ch => ch.isDigit || "+-.eE".contains(ch))

  private def canBeTimestamp(text: String): Boolean =
    text.exists(ch => ch == ':' || ch == 'T' || ch == ' ')

  def normalizeCell(text: String): String =
    val day = if canBeDate(text) then Try(LocalDate.parse(text)).toOption else None
    day match
      case Some(parsed) => parsed.toEpochDay.toString
      case None =>
        val number =
          if canBeNumber(text) then Try(BigDecimal(text)).toOption else None
        number match
          case Some(parsed) => parsed.bigDecimal.stripTrailingZeros.toPlainString
          case None => if canBeTimestamp(text) then timestampMicros(text).getOrElse(text) else text

  private def timestampMicros(text: String): Option[String] =
    val iso = text.trim.replace(' ', 'T')
    val trimmed = if iso.endsWith("Z") then iso.dropRight(1) else iso
    Try(LocalDateTime.parse(trimmed)).toOption.map { moment =>
      val seconds = moment.toEpochSecond(ZoneOffset.UTC)
      (seconds * 1000000L + moment.getNano.toLong / 1000L).toString
    }

  /** True when both cells are the same after normalization, or within float tolerance. */
  def cellsAgree(left: String, right: String): Boolean =
    if normalizeCell(left) == normalizeCell(right) then true
    else
      (parseNumber(left), parseNumber(right)) match
        case (Some(a), Some(b)) if !isIntegerLiteral(left) || !isIntegerLiteral(right) =>
          val largest = if a.abs > b.abs then a.abs else b.abs
          val bound = Tolerance * (if largest > BigDecimal(1) then largest else BigDecimal(1))
          (a - b).abs <= bound
        case _ => false

  private def isIntegerLiteral(text: String): Boolean =
    val trimmed = text.trim
    trimmed.nonEmpty && trimmed.forall(ch => ch.isDigit || ch == '+' || ch == '-')

  private def parseNumber(text: String): Option[BigDecimal] =
    val trimmed = text.trim
    if trimmed.equalsIgnoreCase("nan") || trimmed.equalsIgnoreCase("inf") ||
      trimmed.equalsIgnoreCase("infinity") || trimmed.equalsIgnoreCase("+inf") ||
      trimmed.equalsIgnoreCase("-inf") || trimmed.equalsIgnoreCase("+infinity") ||
      trimmed.equalsIgnoreCase("-infinity")
    then None
    else if canBeDate(trimmed) && Try(LocalDate.parse(trimmed)).isSuccess then None
    else if canBeNumber(trimmed) then Try(BigDecimal(trimmed)).toOption
    else None

  def rowAgree(left: Vector[String], right: Vector[String]): Boolean =
    left.length == right.length && left.zip(right).forall((a, b) => cellsAgree(a, b))

  /** Ordered agreement, or unordered multiset agreement when `ordered` is false. */
  def rowsAgree(
      left: Vector[Vector[String]],
      right: Vector[Vector[String]],
      ordered: Boolean,
  ): Boolean =
    if left.length != right.length then false
    else if ordered then left.zip(right).forall((a, b) => rowAgree(a, b))
    else
      val used = Array.fill(right.length)(false)
      left.forall { row =>
        val at = right.indices.find(index =>
          !used(index) && right.lift(index).exists(ref => rowAgree(row, ref)),
        )
        at match
          case Some(found) =>
            used(found) = true
            true
          case None => false
      }

  // ---------------------------------------------------------------------------------------------
  // Top-level SQL scanning. Depth counts parentheses; quoted text is skipped.

  private final case class Scan(
      depth: Int,
      quote: Char,
      word: String,
      start: Int,
      found: Vector[Int],
      buf: String,
      parts: Vector[String],
  )

  private def scanSql(sql: String, target: String): Scan =
    def closeWord(scan: Scan): Scan =
      val hit =
        if scan.word.toLowerCase(Locale.ROOT) == target && scan.depth == 0 then
          scan.found :+ scan.start
        else scan.found
      scan.copy(word = "", start = -1, found = hit)
    sql.zipWithIndex.foldLeft(Scan(0, 0.toChar, "", -1, Vector.empty, "", Vector.empty)) {
      (scan, item) =>
        val (ch, index) = item
        if scan.quote != 0.toChar then
          val quote = if ch == scan.quote then 0.toChar else scan.quote
          scan.copy(quote = quote, buf = scan.buf + ch)
        else if ch == '\'' || ch == '"' then closeWord(scan).copy(quote = ch, buf = scan.buf + ch)
        else if ch == '(' then closeWord(scan).copy(depth = scan.depth + 1, buf = scan.buf + ch)
        else if ch == ')' then
          closeWord(scan).copy(depth = math.max(0, scan.depth - 1), buf = scan.buf + ch)
        else if ch == ',' && scan.depth == 0 then
          closeWord(scan).copy(buf = "", parts = scan.parts :+ scan.buf)
        else if ch.isLetterOrDigit || ch == '_' then
          val start = if scan.word.isEmpty then index else scan.start
          scan.copy(word = scan.word + ch, start = start, buf = scan.buf + ch)
        else closeWord(scan).copy(buf = scan.buf + ch)
    }

  /** Start indexes of top-level occurrences of a word (case-insensitive). */
  private def topLevelWords(sql: String, word: String): Vector[Int] =
    val target = word.toLowerCase(Locale.ROOT)
    val scan = scanSql(sql, target)
    val tail =
      if scan.word.toLowerCase(Locale.ROOT) == target && scan.depth == 0 then Vector(scan.start)
      else Vector.empty[Int]
    scan.found ++ tail

  /** Splits on top-level commas. */
  private def splitTopLevel(text: String): Vector[String] =
    val scan = scanSql(text, "")
    (scan.parts :+ scan.buf).map(_.trim).filter(_.nonEmpty)

  private def collapse(text: String): String = text.trim.replaceAll("\\s+", " ")

  private def stripSemicolon(sql: String): String =
    val trimmed = sql.trim
    if trimmed.endsWith(";") then trimmed.dropRight(1).trim else trimmed

  /** A top-level LIMIT/OFFSET clause: keyword start, the integer that follows, and its end. */
  private final case class Clause(start: Int, value: Int, end: Int)

  private def clause(sql: String, word: String): Option[Clause] =
    topLevelWords(sql, word).lastOption.flatMap { start =>
      val rest = sql.substring(start + word.length)
      val digits = rest.dropWhile(_.isWhitespace).takeWhile(_.isDigit)
      digits.toIntOption.map { value =>
        val lead = rest.length - rest.dropWhile(_.isWhitespace).length
        Clause(start, value, start + word.length + lead + digits.length)
      }
    }

  /** The top-level LIMIT and OFFSET counts, if a LIMIT exists. */
  def limitOffset(sql: String): Option[(Int, Int)] =
    clause(sql, "limit").map(limit =>
      (limit.value, clause(sql, "offset").map(_.value).getOrElse(0)),
    )

  /** The LIMIT count of a top-level LIMIT clause, if present. */
  def limitOf(sql: String): Option[Int] = limitOffset(sql).map(_._1)

  /** True when the statement has a top-level OFFSET clause. */
  def hasOffset(sql: String): Boolean = clause(sql, "offset").isDefined

  /** Removes top-level LIMIT and OFFSET clauses, keeping ORDER BY. */
  def stripLimitOffset(sql: String): String =
    val text = stripSemicolon(sql)
    val cuts = Vector(clause(text, "limit"), clause(text, "offset")).flatten.sortBy(-_.start)
    collapse(
      cuts.foldLeft(text)((acc, cut) => acc.substring(0, cut.start) + " " + acc.substring(cut.end)),
    )

  /** One ORDER BY item: its expression, direction, and explicit NULLS FIRST/LAST. */
  final case class OrderItem(expr: String, descending: Boolean, nullsFirst: Option[Boolean])

  /** Body of the top-level ORDER BY clause, if present. */
  private def orderBody(sql: String): Option[String] =
    val text = stripSemicolon(sql)
    val lower = text.toLowerCase(Locale.ROOT)
    topLevelWords(text, "order")
      .findLast(at => lower.substring(at + 5).trim.startsWith("by"))
      .map { at =>
        val bodyStart = lower.indexOf("by", at + 5) + 2
        val stops = Vector(clause(text, "limit"), clause(text, "offset")).flatten.map(_.start)
        text.substring(bodyStart, stops.minOption.getOrElse(text.length)).trim
      }

  private def parseOrderItem(raw: String): OrderItem =
    val collapsed = collapse(raw)
    val lowerNulls = collapsed.toLowerCase(Locale.ROOT)
    val (withoutNulls, nullsFirst) =
      if lowerNulls.endsWith(" nulls first") then
        (collapsed.dropRight(" nulls first".length).trim, Some(true))
      else if lowerNulls.endsWith(" nulls last") then
        (collapsed.dropRight(" nulls last".length).trim, Some(false))
      else (collapsed, None)
    val lower = withoutNulls.toLowerCase(Locale.ROOT)
    val descending = lower.endsWith(" desc")
    val expr =
      if descending || lower.endsWith(" asc") then withoutNulls.dropRight(4).trim else withoutNulls
    OrderItem(expr, descending, nullsFirst)

  /** Every top-level ORDER BY item, in order; empty when the statement has no ORDER BY. */
  def orderItems(sql: String): Vector[OrderItem] =
    orderBody(sql)
      .map(body => splitTopLevel(body).map(parseOrderItem))
      .getOrElse(Vector.empty[OrderItem])

  /** True when the statement has a top-level ORDER BY. */
  def hasOrderBy(sql: String): Boolean = orderBody(sql).isDefined

  /** Top-level select items of the outer SELECT. */
  def selectItems(sql: String): Vector[String] =
    val text = stripSemicolon(sql)
    topLevelWords(text, "select").headOption match
      case None => Vector.empty[String]
      case Some(at) =>
        val body = text.substring(at + "select".length)
        val fromAt = topLevelWords(body, "from").headOption.getOrElse(body.length)
        val items = body.substring(0, fromAt).trim
        val stripped =
          if items.toLowerCase(Locale.ROOT).startsWith("distinct ") then
            items.substring("distinct ".length)
          else items
        splitTopLevel(stripped)

  private def aliasOf(item: String): Option[String] =
    val parts = collapse(item).split(" ").toVector
    if parts.length >= 3 && parts.lift(parts.length - 2).exists(_.equalsIgnoreCase("as")) then
      parts.lastOption.map(_.toLowerCase(Locale.ROOT))
    else None

  private def bodyOf(item: String): String =
    val parts = collapse(item).split(" ").toVector
    if parts.length >= 3 && parts.lift(parts.length - 2).exists(_.equalsIgnoreCase("as")) then
      parts.dropRight(2).mkString(" ")
    else collapse(item)

  /** The select-list expression an ORDER BY item refers to, resolving ordinals and aliases. */
  private def keyExpression(item: OrderItem, items: Vector[String]): Option[String] =
    val expr = item.expr
    if expr.nonEmpty && expr.forall(_.isDigit) then
      expr.toIntOption.flatMap(n => items.lift(n - 1)).map(bodyOf)
    else
      val lower = expr.toLowerCase(Locale.ROOT)
      items
        .collectFirst { case it if aliasOf(it).contains(lower) => bodyOf(it) }
        .orElse(Some(expr))

  /**
   * Output column index of an ORDER BY item when it is projected. starNames names the columns of a
   * SELECT *.
   */
  def orderKeyIndex(
      item: OrderItem,
      items: Vector[String],
      starNames: Vector[String],
      width: Int,
  ): Option[Int] =
    val lower = item.expr.toLowerCase(Locale.ROOT)
    val star = items.exists(_.trim == "*")
    val found =
      if item.expr.nonEmpty && item.expr.forall(_.isDigit) then item.expr.toIntOption.map(_ - 1)
      else
        items.zipWithIndex
          .collectFirst { case (it, i) if aliasOf(it).contains(lower) => i }
          .orElse(items.zipWithIndex.collectFirst {
            case (it, i) if bodyOf(it).toLowerCase(Locale.ROOT) == lower => i
          })
          .orElse(
            if star then
              starNames.zipWithIndex.collectFirst {
                case (n, i) if n.toLowerCase(Locale.ROOT) == lower => i
              }
            else None,
          )
          .orElse(if lower.startsWith("count(") && !star then Some(width - 1) else None)
    found.filter(i => i >= 0 && i < width)

  /**
   * Output indexes of every ORDER BY key when all are projected. None when there is no ORDER BY or
   * any key is not projected, so an ordered query with an unparsed key is never a tie.
   */
  def orderKeyIndexes(sql: String, starNames: Vector[String], width: Int): Option[Vector[Int]] =
    val items = orderItems(sql)
    if items.isEmpty || width <= 0 then None
    else
      val resolved = items.map(orderKeyIndex(_, selectItems(sql), starNames, width))
      Option.when(resolved.forall(_.isDefined))(resolved.flatten)

  /**
   * Appends every ORDER BY key to the outer select list as __pk0, __pk1, ..., so a reference
   * result carries its sort keys even when they are not projected.
   */
  def appendOrderKeys(sql: String): Option[String] =
    val text = stripSemicolon(sql)
    val keys = orderItems(text)
    val items = selectItems(text)
    if keys.isEmpty || items.isEmpty then None
    else
      topLevelWords(text, "select").headOption.flatMap { at =>
        val body = text.substring(at + "select".length)
        topLevelWords(body, "from").headOption.map { fromAt =>
          val insertAt = at + "select".length + fromAt
          val extra = keys.zipWithIndex.flatMap { (key, i) =>
            keyExpression(key, items).map(expr => ", (" + expr + ") AS __pk" + i)
          }
          if extra.length != keys.length then text
          else
            text.substring(0, insertAt).stripTrailing + extra.mkString + " " +
              text.substring(insertAt)
        }
      }

  /**
   * Tie-inclusive ordered reference for a LIMIT/OFFSET query: the ordered result with every sort
   * key appended, cut with rank() after the tie group containing position offset + limit, with
   * LIMIT and OFFSET removed. None without LIMIT or ORDER BY.
   */
  def tieReferenceSql(sql: String): Option[String] =
    for
      (limit, offset) <- limitOffset(sql)
      if hasOrderBy(sql)
      keyed <- appendOrderKeys(stripLimitOffset(sql))
    yield
      val order = orderItems(sql).zipWithIndex
        .map { (key, i) =>
          val nulls = key.nullsFirst.map(first => if first then " NULLS FIRST" else " NULLS LAST")
          "__pk" + i + " " + (if key.descending then "DESC" else "ASC") + nulls.getOrElse("")
        }
        .mkString(", ")
      "SELECT * FROM (SELECT *, rank() OVER (ORDER BY " + order + ") AS __profile_rank " +
        "FROM (" + keyed + ") AS __profile_src) AS __profile_ranked " +
        "WHERE __profile_rank <= " + (offset + limit) + " ORDER BY " + order

  // ---------------------------------------------------------------------------------------------
  // Result comparison.

  /** Injective multiset matching: every row of rows pairs with a distinct row of pool. */
  def matchesInjective(rows: Vector[Vector[String]], pool: Vector[Vector[String]]): Boolean =
    def set(owner: Vector[Int], p: Int, row: Int): Vector[Int] =
      owner.zipWithIndex.map((value, i) => if i == p then row else value)
    def assign(row: Int, owner: Vector[Int], seen: Set[Int]): Option[Vector[Int]] =
      pool.indices
        .foldLeft((seen, Option.empty[Vector[Int]])) { (state, p) =>
          val (visited, found) = state
          if found.isDefined || visited.contains(p) then state
          else if !rows.lift(row).exists(r => pool.lift(p).exists(rowAgree(r, _))) then state
          else
            val current = owner.lift(p).getOrElse(-1)
            val placed = set(owner, p, row)
            val next = if current == -1 then Some(placed) else assign(current, placed, visited + p)
            (visited + p, next)
        }
        ._2
    def loop(row: Int, owner: Vector[Int]): Boolean =
      if row >= rows.length then true
      else assign(row, owner, Set.empty).exists(next => loop(row + 1, next))
    rows.length <= pool.length && loop(0, Vector.fill(pool.length)(-1))

  /**
   * Injective matching on the first `width` cells. An exact normalized match uses a hash index, so
   * an all-tied ORDER BY LIMIT group is linear in its size; tolerance or short rows fall back to
   * [[matchesInjective]] on the projected rows.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.SeqApply"))
  private def matchesInjectiveProjected(
      rows: Vector[Vector[String]],
      pool: Vector[Vector[String]],
      width: Int,
  ): Boolean =
    if rows.length > pool.length then false
    else if width <= 0 || rows.exists(_.length < width) || pool.exists(_.length < width) then false
    else
      val available = new java.util.HashMap[Vector[String], Integer]()
      var p = 0
      while p < pool.length do
        val key = exactKey(pool(p), width)
        val current = available.get(key)
        available.put(key, if current == null then 1 else current.intValue + 1)
        p += 1
      var matched = 0
      var r = 0
      while r < rows.length do
        val key = exactKey(rows(r), width)
        val current = available.get(key)
        if current != null && current.intValue > 0 then
          available.put(key, current.intValue - 1)
          matched += 1
        r += 1
      if matched == rows.length then true
      else
        val projectedRows = rows.map(_.take(width))
        val projectedPool = pool.map(_.take(width))
        matchesInjective(projectedRows, projectedPool)

  @SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.SeqApply"))
  private def exactKey(row: Vector[String], width: Int): Vector[String] =
    val out = new Array[String](width)
    var index = 0
    while index < width do
      out(index) = normalizeCell(row(index))
      index += 1
    out.toVector

  @SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.SeqApply"))
  private def keyCellsAgree(
      left: Vector[String],
      right: Vector[String],
      width: Int,
      keyCount: Int,
  ): Boolean =
    var index = 0
    var same = true
    while index < keyCount && same do
      same = cellsAgree(left(width + index), right(width + index))
      index += 1
    same

  private final case class Group(rows: Vector[Vector[String]], required: Int, full: Boolean)

  /**
   * Validates ORDER BY ... LIMIT limit [OFFSET offset] results against the ordered, keyed
   * reference from tieReferenceSql. Reference rows are width projected columns followed by one
   * column per sort key (and a trailing rank). Rows are grouped by full sort-key tuple. Groups
   * wholly inside the window must match exactly; a group straddling the window start or end
   * contributes exactly its overlap count, chosen from that group; each result must be ordered by
   * group; matching is injective, so duplicates cannot reuse one reference row.
   */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Var",
      "org.wartremover.warts.SeqApply",
      "org.wartremover.warts.MutableDataStructures",
    ),
  )
  def tieWindow(
      left: Vector[Vector[String]],
      right: Vector[Vector[String]],
      reference: Vector[Vector[String]],
      width: Int,
      keyCount: Int,
      limit: Int,
      offset: Int,
  ): Boolean =
    if limit <= 0 || offset < 0 || keyCount <= 0 || width <= 0 then false
    else if reference.exists(_.length < width + keyCount) then false
    else
      // Group boundaries first, comparing key cells in place: slicing every reference row and
      // copying the whole tie group per fold step is quadratic on a large tie.
      val boundaries = Vector.newBuilder[Int]
      boundaries += 0
      var hasPrevious = false
      var previousRow = Vector.empty[String]
      var at = 0
      while at < reference.length do
        val row = reference(at)
        if hasPrevious && !keyCellsAgree(previousRow, row, width, keyCount) then
          boundaries += at
          previousRow = row
        else if !hasPrevious then
          hasPrevious = true
          previousRow = row
        at += 1
      val groupStarts = boundaries.result()
      val groups = groupStarts.zipWithIndex.map { case (start, groupAt) =>
        reference.slice(start, groupStarts.lift(groupAt + 1).getOrElse(reference.length))
      }
      val starts = groups.scanLeft(0)((sum, group) => sum + group.length)
      val total = starts.lastOption.getOrElse(0)
      val end = math.min(offset + limit, total)
      val expected = math.max(0, end - offset)
      val active = groups.zipWithIndex.flatMap { (group, g) =>
        val from = math.max(starts.lift(g).getOrElse(0), offset)
        val until = math.min(starts.lift(g + 1).getOrElse(0), end)
        val overlap = math.max(0, until - from)
        Option.when(overlap > 0)(Group(group, overlap, overlap == group.length))
      }
      def valid(result: Vector[Vector[String]]): Boolean =
        result.length == expected && active.map(_.required).sum == expected && {
          val bounds = active.scanLeft(0)((sum, group) => sum + group.required)
          active.zipWithIndex.forall { (group, g) =>
            val segment =
              result.slice(bounds.lift(g).getOrElse(0), bounds.lift(g + 1).getOrElse(0))
            if group.full then
              segment.length == group.rows.length &&
              matchesInjectiveProjected(segment, group.rows, width) &&
              matchesInjectiveProjected(group.rows, segment, width)
            else matchesInjectiveProjected(segment, group.rows, width)
          }
        }
      valid(left) && valid(right)

  /** A LIMIT result with no ORDER BY: any distinct rows from the full result are legal. */
  def unorderedLimit(
      left: Vector[Vector[String]],
      right: Vector[Vector[String]],
      reference: Vector[Vector[String]],
      limit: Int,
  ): Boolean =
    limit > 0 && left.length == math.min(limit, reference.length) && right.length == left.length &&
      matchesInjective(left, reference) && matchesInjective(right, reference)

  /**
   * Tie check for ordered results whose rows are the same multiset in a different order: the full
   * sort-key tuple must agree position by position. None (no ORDER BY, or a key that is not
   * projected) is never a tie.
   */
  def keysAgree(
      left: Vector[Vector[String]],
      right: Vector[Vector[String]],
      keyIndexes: Option[Vector[Int]],
  ): Boolean =
    keyIndexes match
      case None => false
      case Some(indexes) =>
        indexes.nonEmpty && left.length == right.length &&
        left.forall(row => indexes.forall(i => row.lift(i).isDefined)) &&
        right.forall(row => indexes.forall(i => row.lift(i).isDefined)) &&
        left.zip(right).forall { (a, b) =>
          indexes.forall { i =>
            a.lift(i).zip(b.lift(i)).exists((x, y) => cellsAgree(x, y))
          }
        }

  /**
   * Resolves the ClickBench hits source. An empty PROFILE_HITS_PATH uses the generated file; a set
   * value must exist, or the profile fails loudly instead of silently generating.
   */
  def resolveHitsPath(
      envValue: Option[String],
      generated: Path,
      exists: Path => Boolean,
  ): Either[String, Path] =
    envValue.filter(_.trim.nonEmpty) match
      case None => Right[String, Path](generated)
      case Some(raw) =>
        val path = Path.of(raw.trim)
        if exists(path) then Right[String, Path](path)
        else
          Left[String, Path](s"PROFILE_HITS_PATH is set to '$raw' but no file exists at that path")

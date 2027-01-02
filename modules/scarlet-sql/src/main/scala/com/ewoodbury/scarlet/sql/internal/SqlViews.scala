package com.ewoodbury.scarlet.sql.internal

import java.util.Locale

import scala.jdk.CollectionConverters.*

import net.sf.jsqlparser.schema.Table
import net.sf.jsqlparser.statement.Statement
import net.sf.jsqlparser.statement.create.view.CreateView
import net.sf.jsqlparser.statement.select.{
  AllColumns,
  ParenthesedSelect,
  PlainSelect,
  Select,
  SetOperationList,
}

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.api.internal.{DatasetPlans, EngineSnapshot, EngineView}
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.{ScarletFailure, WideInput}
import com.ewoodbury.scarlet.sql.QueryResult

/**
 * Views in the engine catalog.
 *
 * A view stores its query text and optional column list, never rows. Reading it binds the stored
 * query again against the catalog snapshot then in force, in its own scope: outer CTEs and
 * caller-supplied tables are not visible, its own CTEs are. A `SELECT *` body therefore sees the
 * columns of the base table as they are at read time. Direct and indirect cycles are found through
 * the stack of definitions being expanded and named; reading a view whose base table was dropped
 * fails at that table, as DuckDB does.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Var",
    "org.wartremover.warts.IsInstanceOf",
    "org.wartremover.warts.AsInstanceOf",
    "org.wartremover.warts.Null",
    "org.wartremover.warts.SeqApply",
    "org.wartremover.warts.Recursion",
    "org.wartremover.warts.Nothing",
    "org.wartremover.warts.MutableDataStructures",
    "org.wartremover.warts.IterableOps",
  ),
)
private[sql] object SqlViews:

  /** The view definitions currently being expanded, outer to inner, by identity. */
  private val expanding: scala.util.DynamicVariable[List[EngineView]] =
    scala.util.DynamicVariable(Nil)

  private[sql] def inView: Boolean = expanding.value.nonEmpty

  private val CarrierTable = "\u200bscarlet_view_row"
  private val CarrierColumn = "\u200b"

  private val carrierRows: Dataset[Row] =
    DatasetPlans.ofColumns(Vector(WideInput.ints(CarrierColumn, Array(0))), 1)

  /**
   * The rows of `view` over `snapshot`. The body binds in its own scope, and any view it reads
   * expands against the same snapshot.
   */
  private[sql] def rowsOf(view: EngineView, snapshot: EngineSnapshot): Dataset[Row] =
    if expanding.value.exists(_.eq(view)) then
      throw ScarletFailure.user(
        s"""infinite recursion detected: attempting to recursively bind view "${view.name}"""",
      )
    else
      val parsed = parseBody(view)
      val hasCarrier = injectCarrier(parsed)
      val base =
        if hasCarrier then snapshot.tables + (CarrierTable -> carrierRows)
        else snapshot.tables
      expanding.withValue(view :: expanding.value) {
        val rows = SqlShared.rowsOnly(parsed, base, parsed) {
          bodyRows(parsed, base)
        }
        applyColumns(rows, view)
      }

  /** Validates a definition at creation, binding it without executing any action. */
  private[sql] def validate(view: EngineView, snapshot: EngineSnapshot): Unit =
    SqlConvert.explaining.withValue(true) {
      val _ = rowsOf(view, snapshot)
    }

  private def parseBody(view: EngineView): Select =
    SqlParse.parse(view.query) match
      case select: Select => select
      case other => SqlConvert.unsupported(other)

  private def bodyRows(select: Select, tables: Map[String, Dataset[Row]]): QueryResult =
    select match
      case plain: PlainSelect =>
        SqlConvert.convert(plain, tables, SqlConvert.explaining.value, asRows = true)
      case set: SetOperationList =>
        SqlUnion(set, tables, explainOnly = SqlConvert.explaining.value)
      case parenthesed: ParenthesedSelect => bodyRows(parenthesed.getSelect, tables)
      case other => SqlConvert.unsupported(other)

  /**
   * A plain select with no FROM is one row. A carrier table that no user column can name gives it
   * that row; a bare `SELECT *` stays refused so the carrier is never published. The same applies
   * to every arm of a set operation and to the body of a WITH item. The parsed tree is private to
   * this expansion, so setting the from item mutates nothing shared.
   */
  private def injectCarrier(select: Select): Boolean = select match
    case plain: PlainSelect =>
      val from = plain.getFromItem
      val own =
        if from == null then
          if bareStar(plain) then throw ScarletFailure.unsupported("SELECT * needs a FROM")
          val table = new Table(CarrierTable)
          table.setName(CarrierTable)
          plain.setFromItem(table)
          true
        else false
      val items = Option(plain.getWithItemsList)
        .map(_.asScala.toVector)
        .getOrElse(Vector.empty)
      val inner = items.foldLeft(false) { (found, item) =>
        val select = Option(item.getSelect)
        select match
          case Some(parenthesed: ParenthesedSelect) =>
            injectCarrier(parenthesed.getSelect) || found
          case _ => found
      }
      own || inner
    case set: SetOperationList =>
      val arms = Option(set.getSelects).map(_.asScala.toVector).getOrElse(Vector.empty)
      val own = arms.foldLeft(false)((found, arm) => injectCarrier(arm) || found)
      val items = Option(set.getWithItemsList)
        .map(_.asScala.toVector)
        .getOrElse(Vector.empty)
      val inner = items.foldLeft(false) { (found, item) =>
        Option(item.getSelect) match
          case Some(parenthesed: ParenthesedSelect) =>
            injectCarrier(parenthesed.getSelect) || found
          case _ => found
      }
      own || inner
    case parenthesed: ParenthesedSelect => injectCarrier(parenthesed.getSelect)
    case _ => false

  private def bareStar(plain: PlainSelect): Boolean =
    SqlConvert.itemsOf(plain) match
      case List(item) =>
        val expression = item.getExpression
        if expression == null then false
        else
          SqlConvert.unwrap(expression) match
            case _: net.sf.jsqlparser.statement.select.AllTableColumns => false
            case star: AllColumns =>
              val excepted = star.getExceptColumns
              val replaced = star.getReplaceExpressions
              (excepted == null || excepted.isEmpty) && (replaced == null || replaced.isEmpty)
            case _ => false
      case _ => false

  /**
   * Applies the view's column-name list, then makes repeated output names unique as `_1`, `_2`.
   */
  private def applyColumns(rows: Dataset[Row], view: EngineView): Dataset[Row] =
    val fields = SqlConvert.fieldsOf(rows)
    val listed = view.columns.getOrElse(Vector.empty)
    if listed.size > fields.size then
      throw ScarletFailure.user("more VIEW aliases than columns in the query result")
    val raw = listed ++ fields.drop(listed.size).map(_.name)
    val names = uniqueNames(raw)
    if names == fields.map(_.name) then rows
    else rows.projectColumns(names.zipWithIndex.map((name, at) => (at, name)))

  private def uniqueNames(raw: Vector[String]): Vector[String] =
    val used = scala.collection.mutable.HashSet.empty[String]
    raw.map { name =>
      val base = if name == null then "" else name
      var candidate = base
      var suffix = 1
      while !used.add(lower(candidate)) do
        candidate = s"${base}_$suffix"
        suffix += 1
      candidate
    }

  private def lower(name: String): String = name.toLowerCase(Locale.ROOT)

  // --- parser rewrite and option checks ---

  /**
   * Rewrites the `IF NOT EXISTS` that JSqlParser rejects in `CREATE VIEW`. Returns the text to
   * parse, with those tokens blanked out, and whether they were present. `CREATE RECURSIVE VIEW`
   * and `CREATE VIEW ... WITH (...)` options are refused by name before the parser sees them.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Return"))
  private[sql] def rewriteCreate(text: String): (String, Boolean) =
    val tokens = scan(text)
    if tokens.isEmpty || !word(tokens(0), "create") then (text, false)
    else
      var at = 1
      def nextIs(expected: String): Boolean = at < tokens.size && word(tokens(at), expected)
      if nextIs("or") then
        if at + 1 < tokens.size && word(tokens(at + 1), "replace") then at += 2
        else return (text, false)
      var recursive = false
      var foundView = false
      var stop = false
      while at < tokens.size && !stop do
        val token = tokens(at)
        if !token.word then return (text, false)
        token.text.toLowerCase(Locale.ROOT) match
          case "temp" | "temporary" | "global" | "local" | "unlogged" | "materialized" |
              "secure" =>
            at += 1
          case "recursive" =>
            recursive = true
            at += 1
          case "view" =>
            foundView = true
            stop = true
          case _ => return (text, false)
      if !foundView then (text, false)
      else
        if recursive then
          throw ScarletFailure.unsupported("CREATE RECURSIVE VIEW is not supported")
        var cursor = at + 1
        var ifStart = -1
        var ifEnd = -1
        var had = false
        if cursor + 2 < tokens.size && word(tokens(cursor), "if") &&
          word(tokens(cursor + 1), "not") && word(tokens(cursor + 2), "exists")
        then
          had = true
          ifStart = tokens(cursor).start
          ifEnd = tokens(cursor + 2).end
          cursor += 3
        var depth = 0
        var sawAs = false
        while cursor < tokens.size && !sawAs do
          val token = tokens(cursor)
          if token.word && token.text.equalsIgnoreCase("as") && depth == 0 then sawAs = true
          else if token.word && token.text.equalsIgnoreCase("with") && depth == 0 then
            throw ScarletFailure.unsupported("CREATE VIEW WITH options is not supported")
          else
            if !token.word && token.text == "(" then depth += 1
            else if !token.word && token.text == ")" then depth = math.max(0, depth - 1)
            cursor += 1
        val rewritten =
          if had then
            text.substring(0, ifStart) + (" " * (ifEnd - ifStart)) + text.substring(ifEnd)
          else text
        (rewritten, had)

  /** Sets the marker on a parsed view whose `IF NOT EXISTS` the rewrite removed. */
  private[sql] def markIfNotExists(statement: Statement, had: Boolean): Unit =
    if had then
      statement match
        case view: CreateView => view.setIfNotExists(true)
        case _ => ()

  private final case class Token(text: String, start: Int, end: Int, word: Boolean)

  private def word(token: Token, expected: String): Boolean =
    token.word && token.text.equalsIgnoreCase(expected)

  @SuppressWarnings(Array("org.wartremover.warts.MutableDataStructures"))
  private def scan(text: String): Vector[Token] =
    val found = Vector.newBuilder[Token]
    val length = text.length
    var at = 0
    while at < length do
      val c = text.charAt(at)
      val next = if at + 1 < length then text.charAt(at + 1) else '\u0000'
      if c.isWhitespace then at += 1
      else if c == '-' && next == '-' then
        at += 2
        while at < length && text.charAt(at) != '\n' do at += 1
      else if c == '/' && next == '*' then
        at += 2
        var depth = 1
        while at < length && depth > 0 do
          val d = text.charAt(at)
          val e = if at + 1 < length then text.charAt(at + 1) else '\u0000'
          if d == '/' && e == '*' then
            depth += 1
            at += 2
          else if d == '*' && e == '/' then
            depth -= 1
            at += 2
          else at += 1
      else if c == '\'' || c == '"' || c == '`' then
        val start = at
        val quote = c
        at += 1
        var closed = false
        while at < length && !closed do
          val d = text.charAt(at)
          if d == quote then
            if at + 1 < length && text.charAt(at + 1) == quote then at += 2
            else
              at += 1
              closed = true
          else at += 1
        found += Token(text.substring(start, at), start, at, false)
      else if isWordChar(c) then
        val start = at
        while at < length && isWordChar(text.charAt(at)) do at += 1
        found += Token(text.substring(start, at), start, at, true)
      else
        found += Token(c.toString, at, at + 1, false)
        at += 1
    found.result()

  private def isWordChar(c: Char): Boolean =
    (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
      c == '_' || c == '$'

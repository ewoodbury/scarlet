package com.ewoodbury.scarlet.sql.internal

import java.util.Locale
import java.util.regex.Pattern

import scala.jdk.CollectionConverters.*

import net.sf.jsqlparser.expression.*
import net.sf.jsqlparser.expression.operators.arithmetic.{Addition, Subtraction}
import net.sf.jsqlparser.expression.operators.relational.{
  EqualsTo,
  InExpression,
  ParenthesedExpressionList,
}
import net.sf.jsqlparser.schema.{Column, Table}
import net.sf.jsqlparser.statement.select.*

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.internal.WideFields
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind, Row}

/**
 * The rows and columns that the uses of a `WITH` table can read. The table runs once for all of
 * its uses, so what one of them leaves out cannot be left out of it.
 *
 *   - When every use holds a column equal to constants, such as `a.year = 2001` and
 *     `b.year = 2002`, the table needs only the rows with one of them. Every filter stays where it
 *     was written. A `WHERE` runs after the joins beside it, and is never true for a row an outer
 *     join filled with nulls, so a row without one of the constants is in no result.
 *   - A column whose name is nowhere else in the statement is not needed.
 *
 * Both are decided from the text of the statement too, which has every mention of the table. When
 * one of them is not understood, the table keeps all of its rows and columns.
 */
private[sql] object SqlWithNeeds:

  /** For each column, by its name in small letters, the constants it may have. */
  private type Held = Map[String, Set[Constant]]

  /** One use of the table: its alias or name, and the columns it holds constant. */
  private final case class Use(label: String, held: Held)

  private enum Constant:
    case Whole(value: Long)
    case Text(value: String)

  /** `rows` of the table `item`, without what no use of it in `select` can read. */
  def narrowed(rows: Dataset[Row], item: WithItem[?], select: Select): Dataset[Row] =
    val name = SqlCte.nameOf(item)
    val (whole, own) = (select.toString, item.toString)
    val at = whole.indexOf(own)
    if at < 0 || !name.matches("\\w+") then rows
    else
      val rest = whole.substring(0, at) + " " + whole.substring(at + own.length)
      val found = uses(select, name) ++ itemsOf(select).flatMap(uses(_, name))
      // A column may have the table's name too, as in `a.t` where `a` is a use of `t`.
      val labels = (name +: found.map(_.label)).filter(_.matches("\\w+")).distinct.mkString("|")
      val mention = s"(?<!\\b(?:$labels)\"?\\.\"?)\\b$name\\b(?!\"?\\s*\\.)"
      columnsRead(rowsRead(rows, name, found, count(mention, rest)), name, rest, mention)

  private def rowsRead(
      rows: Dataset[Row],
      name: String,
      found: Vector[Use],
      mentions: Int,
  ): Dataset[Row] =
    // A use inside an expression or below another WITH is not among those found.
    if found.isEmpty || found.size != mentions then rows
    else
      val shared =
        found.map(_.held.keySet).reduceOption(_.intersect(_)).getOrElse(Set.empty[String])
      val tests =
        fieldsOf(rows).filter(field => shared.contains(key(field.name))).flatMap { field =>
          val wanted = found.flatMap(_.held.getOrElse(key(field.name), Set.empty[Constant])).toSet
          Option.when(wanted.forall(fits(_, field.kind)))(test(field.name, wanted.toVector))
        }
      if tests.isEmpty then rows
      else
        val frame = SqlConvert.Frame(rows, 0, Set(name), Map.empty[String, Dataset[Row]])
        SqlPred.keep(frame, tests.toList).rows

  /**
   * Leaves out the columns that `rest` does not name. It keeps all of them for a `*` that is no
   * product and no `COUNT(*)`, a `NATURAL` join, a use that names its columns by position, and a
   * use that does not follow `FROM`, `JOIN` or a comma.
   */
  private def columnsRead(
      rows: Dataset[Row],
      name: String,
      rest: String,
      mention: String,
  ): Dataset[Row] =
    val fields = fieldsOf(rows)
    val plain = count(s"(\\bfrom|\\bjoin|,)\\s*\\(*\"?$mention", rest)
    val all = count(mention, rest) != plain || Vector(
      "(\\bselect|\\bdistinct|\\ball|,|\\.|\\))\\s*\\*",
      "\\bnatural\\b",
      s"\\b$name\"?(\\s+as)?\\s+\"?\\w+\"?\\s*\\(",
    ).exists(count(_, rest) > 0)
    val needed = fields.zipWithIndex.filter { (field, _) =>
      !field.name.matches("\\w+") || count(s"\\b${field.name}\\b", rest) > 0
    }
    if all || fields.isEmpty || needed.sizeCompare(fields) == 0 then rows
    else
      val kept = if needed.isEmpty then fields.zipWithIndex.take(1) else needed
      rows.projectColumns(kept.map((field, ordinal) => (ordinal, field.name)))

  private def fieldsOf(rows: Dataset[Row]): Vector[ColumnField] =
    WideFields.known(rows.plan).getOrElse(Vector.empty[ColumnField])

  private def count(pattern: String, text: String): Int =
    val flags = Pattern.CASE_INSENSITIVE | Pattern.UNICODE_CASE | Pattern.UNICODE_CHARACTER_CLASS
    Pattern.compile(pattern, flags).matcher(text).results().count().toInt

  private def key(name: String): String = name.toLowerCase(Locale.ENGLISH)

  private def itemsOf(select: Select): Vector[Select] =
    Option(select.getWithItemsList).toVector
      .flatMap(_.asScala)
      .flatMap(item => Option(item.getSelect))

  private def test(column: String, wanted: Vector[Constant]): Expression =
    val quoted = "\"" + column.replace("\"", "\"\"") + "\""
    val literals: Vector[Expression] = wanted.map {
      case Constant.Whole(value) if value < 0 => new SignedExpression('-', whole(-value))
      case Constant.Whole(value) => whole(value)
      case Constant.Text(value) => new StringValue(value.replace("'", "''"))
    }
    literals match
      case Vector(only) => new EqualsTo(new Column(quoted), only)
      case more =>
        new InExpression(
          new Column(quoted),
          new ParenthesedExpressionList[Expression](more.asJava),
        )

  private def whole(value: Long): Expression = new LongValue(value)

  private def fits(constant: Constant, kind: ColumnKind): Boolean = (constant, kind) match
    case (Constant.Whole(value), ColumnKind.Int32) => value.isValidInt && value != Int.MinValue
    case (Constant.Whole(value), ColumnKind.Int64) => value != Long.MinValue
    case (Constant.Text(_), ColumnKind.Utf8) => true
    case _ => false

  /** What each use of `name` in a `FROM` of `select` holds constant. */
  private def uses(select: Select, name: String): Vector[Use] = select match
    case plain: PlainSelect =>
      val items = Option(plain.getFromItem).toVector ++
        Option(plain.getJoins).toVector.flatMap(_.asScala).map(_.getRightItem)
      items.flatMap {
        case table: Table if named(table, name) =>
          val label = Option(table.getAlias).fold(name)(SqlNames.alias)
          Vector(Use(label, heldIn(Option(plain.getWhere), label, alone = items.sizeIs == 1)))
        case inner: ParenthesedSelect if itemsOf(inner).isEmpty => below(inner, name)
        case _ => Vector.empty[Use]
      }
    case set: SetOperationList =>
      Option(set.getSelects).toVector.flatMap(_.asScala).flatMap { arm =>
        if itemsOf(arm).isEmpty then uses(arm, name) else Vector.empty[Use]
      }
    case inner: ParenthesedSelect => below(inner, name)
    case _ => Vector.empty[Use]

  private def below(inner: ParenthesedSelect, name: String): Vector[Use] =
    Option(inner.getSelect).toVector
      .filter(itemsOf(_).isEmpty)
      .flatMap(uses(_, name))

  private def named(table: Table, name: String): Boolean =
    Option(SqlNames.table(table)).exists(_.equalsIgnoreCase(name))

  private def heldIn(where: Option[Expression], label: String, alone: Boolean): Held =
    def columnOf(expr: Expression): Option[String] = SqlConvert.unwrap(expr) match
      case column: Column =>
        val table = Option(column.getTable).flatMap(found => Option(SqlNames.table(found)))
        val own = table.fold(alone)(_.equalsIgnoreCase(label))
        Option.when(own)(key(SqlNames.column(column)))
      case _ => None
    val pairs = where.toList.flatMap(SqlFrom.conjuncts).flatMap {
      case equal: EqualsTo =>
        for
          column <- columnOf(equal.getLeftExpression)
            .orElse(columnOf(equal.getRightExpression))
          value <- constant(equal.getRightExpression)
            .orElse(constant(equal.getLeftExpression))
        yield (column, Set(value))
      case in: InExpression if !in.isNot =>
        for
          column <- columnOf(in.getLeftExpression)
          values <- constants(in.getRightExpression)
        yield (column, values)
      case _ => None
    }
    pairs.groupMapReduce(_._1)(_._2)(_.intersect(_))

  private def constants(list: Expression): Option[Set[Constant]] = list match
    case values: ParenthesedExpressionList[?] =>
      val found = values.asScala.toVector.map(constant)
      Option.when(found.nonEmpty && found.forall(_.isDefined))(found.flatten.toSet)
    case _ => None

  /** A whole number or a string, or a sum of whole numbers such as `2001 + 1`. */
  private def constant(expr: Expression): Option[Constant] = SqlConvert.unwrap(expr) match
    case text: StringValue if text.getPrefix == null =>
      Some(Constant.Text(text.getNotExcapedValue))
    case other => number(other).map(Constant.Whole(_))

  private def number(expr: Expression): Option[Long] = SqlConvert.unwrap(expr) match
    case value: LongValue => value.getStringValue.toLongOption
    case signed: SignedExpression if signed.getSign == '-' =>
      number(signed.getExpression).filter(_ != Long.MinValue).map(value => -value)
    case sum: Addition => both(sum)(Math.addExact)
    case rest: Subtraction => both(rest)(Math.subtractExact)
    case _ => None

  private def both(expr: BinaryExpression)(apply: (Long, Long) => Long): Option[Long] =
    for
      left <- number(expr.getLeftExpression)
      right <- number(expr.getRightExpression)
      // The engine adds small numbers as it does large ones, and here neither can overflow.
      if left.isValidInt && right.isValidInt
    yield apply(left, right)

package com.ewoodbury.scarlet.sql.internal

import java.util.Locale
import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong}

import scala.jdk.CollectionConverters.*

import net.sf.jsqlparser.expression.*
import net.sf.jsqlparser.statement.select.{FromItem, TableFunction}

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{MemoryScope, Reservation, ScarletFailure}

/**
 * `range` and `generate_series` as one bigint column.
 *
 * `range` stops before the end. `generate_series` keeps the end when a step lands on it. Values
 * are filled a batch at a time, and each batch is counted in the query's memory account. A date or
 * timestamp argument stays refused until intervals can step a series.
 */
private[sql] object SqlSeries:

  /** Rows written into one batch. A series longer than this is more than one batch. */
  private val Batch = 1024

  /** One bigint column: eight bytes, plus the per-row price a retained batch uses. */
  private val BytesPerRow = 24L

  /**
   * A `range` or `generate_series` call, or an ordinary relation when `item` is not a table
   * function.
   */
  def opened(
      item: FromItem,
      tables: Map[String, Dataset[Row]],
  ): (String, Dataset[Row], Boolean) = item match
    case function: TableFunction => open(function)
    case _ =>
      val found = SqlConvert.relation(item)
      (found.name, SqlConvert.resolve(tables, found.stored), found.aliased)

  /** The table name, the rows, and whether an alias publishes that name. */
  def open(table: TableFunction): (String, Dataset[Row], Boolean) =
    if Option(table.getPivot).isDefined || Option(table.getUnPivot).isDefined then
      SqlConvert.unsupported(table)
    val function = Option(table.getFunction).getOrElse(SqlConvert.unsupported(table))
    val kind = Option(function.getName).map(lower).getOrElse("")
    val (inclusive, defaultName) = kind match
      case "range" => (false, "range")
      case "generate_series" => (true, "generate_series")
      case _ => SqlConvert.unsupported(table)
    val bounds = series(kind, SqlConvert.arguments(function), inclusive)
    val (tableName, columnName, aliased) = labels(table, defaultName)
    val rows = Dataset.fromSource(new SeriesSource(columnName, bounds))
    (tableName, rows, aliased)

  private def series(kind: String, args: List[Expression], inclusive: Boolean): Bounds =
    val numbers = args.map(bound)
    val (start, stop, step) = (kind, numbers) match
      case ("range", List(end)) => (0L, end, 1L)
      case ("range", List(from, end)) => (from, end, 1L)
      case ("range", List(from, end, by)) => (from, end, by)
      case ("generate_series", List(from, end)) => (from, end, 1L)
      case ("generate_series", List(from, end, by)) => (from, end, by)
      case ("range", _) =>
        throw ScarletFailure.user("range takes one, two, or three integers")
      case _ =>
        throw ScarletFailure.user("generate_series takes two or three integers")
    if step == 0L then throw ScarletFailure.user("a range step of zero is not supported")
    if step == Long.MinValue then
      throw ScarletFailure.user("a range step does not fit in a bigint")
    Bounds(start, step, countOf(start, stop, step, inclusive))

  private def bound(expr: Expression): Long =
    val plain = SqlConvert.unwrap(expr)
    if temporal(plain) then
      throw ScarletFailure.unsupported("a date or timestamp series is not supported")
    integer(plain).getOrElse(SqlConvert.unsupported(plain))

  private def temporal(expr: Expression): Boolean = expr match
    case _: IntervalExpression | _: DateTimeLiteralExpression | _: DateValue | _: TimestampValue |
        _: TimeValue | _: TimeKeyExpression =>
      true
    case cast: CastExpression =>
      Option(cast.getColDataType)
        .flatMap(typ => Option(typ.getDataType))
        .exists(temporalType)
    case _ => false

  private def temporalType(name: String): Boolean =
    val lowerName = name.trim.toLowerCase(Locale.ROOT)
    lowerName == "date" || lowerName == "time" || lowerName == "datetime" ||
    lowerName.startsWith("timestamp")

  private def integer(expr: Expression): Option[Long] = expr match
    case value: LongValue => Some(value.getValue)
    case signed: SignedExpression =>
      signed.getExpression match
        case inner: LongValue if signed.getSign == '-' => Some(negate(inner.getValue))
        case inner: LongValue if signed.getSign == '+' => Some(inner.getValue)
        case _ => None
    case _ => None

  private def negate(value: Long): Long =
    try Math.negateExact(value)
    catch
      case _: ArithmeticException =>
        throw ScarletFailure.user("a range does not fit in a bigint")

  /** How many values the series holds. Empty when the step never moves toward `stop`. */
  private def countOf(start: Long, stop: Long, step: Long, inclusive: Boolean): Long =
    val forward = step > 0
    val empty =
      if forward then if inclusive then start > stop else start >= stop
      else if inclusive then start < stop
      else start <= stop
    if empty then 0L
    else
      val span =
        if forward then
          val width = subtract(stop, start)
          if inclusive then width else subtract(width, 1L)
        else
          val width = subtract(start, stop)
          if inclusive then width else subtract(width, 1L)
      val magnitude = if forward then step else Math.negateExact(step)
      Math.addExact(span / magnitude, 1L)

  private def subtract(left: Long, right: Long): Long =
    try Math.subtractExact(left, right)
    catch
      case _: ArithmeticException =>
        throw ScarletFailure.user("a range does not fit in a bigint")

  private def labels(
      table: TableFunction,
      defaultName: String,
  ): (String, String, Boolean) =
    val alias = Option(table.getAlias)
    val tableName = alias.map(SqlNames.alias).filter(name => name.nonEmpty).getOrElse(defaultName)
    val columns = alias
      .flatMap(found => Option(found.getAliasColumns))
      .map(_.asScala.toList)
      .getOrElse(Nil)
    val columnName = columns match
      case Nil => defaultName
      case List(only) =>
        Option(SqlNames.bare(only.name)).filter(_.nonEmpty) match
          case Some(bare) => bare
          case None => SqlConvert.unsupported(table)
      case _ => throw ScarletFailure.user(s"$defaultName gives one column")
    val aliased = alias.exists { found =>
      val label = SqlNames.alias(found)
      label.nonEmpty && !label.equalsIgnoreCase(defaultName)
    }
    (tableName, columnName, aliased)

  private def lower(name: String): String = name.toLowerCase(Locale.ROOT)

  /** Inclusive start, the step, and how many values that walk produces. */
  private final case class Bounds(start: Long, step: Long, total: Long)

  private final class SeriesSource(column: String, bounds: Bounds) extends TableSource:

    val schema: Vector[ColumnField] = Vector(ColumnField(column, ColumnKind.Int64))

    override val estimatedRows: Option[Long] = Some(bounds.total)

    def scan(projection: Option[Seq[String]], limit: Option[Long]): ColumnarCursor =
      val names = projection.map(_.toVector).getOrElse(schema.map(_.name))
      if names != Vector(column) then
        throw new IllegalArgumentException(s"column ${names.mkString(", ")} is not in the table")
      new SeriesCursor(column, bounds, limit)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private final class SeriesCursor(column: String, bounds: Bounds, limit: Option[Long])
      extends ColumnarCursor:

    private val room = new Reservation(MemoryScope.current)
    private val produced = new AtomicLong(0L)
    private val open = new AtomicBoolean(true)

    private val cap: Long = limit match
      case Some(rows) if rows < bounds.total => math.max(rows, 0L)
      case _ => bounds.total

    def hasNext: Boolean = open.get() && produced.get() < cap

    def next(): ColumnarBatch =
      if !hasNext then throw new NoSuchElementException("range cursor is exhausted")
      val index = produced.get()
      val count = math.min(Batch.toLong, cap - index).toInt
      val values = new Array[Long](count)
      var row = 0
      while row < count do
        values(row) = at(index + row.toLong)
        row += 1
      val _ = produced.addAndGet(count.toLong)
      room.set(count.toLong * BytesPerRow)
      Column.batch(Vector(Column.int64(column, values)))

    def close(): Unit =
      if open.compareAndSet(true, false) then room.close()

    private def at(index: Long): Long =
      try Math.addExact(bounds.start, Math.multiplyExact(index, bounds.step))
      catch
        case _: ArithmeticException =>
          throw ScarletFailure.user("a range does not fit in a bigint")

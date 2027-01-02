package com.ewoodbury.scarlet.sql.internal

import java.util.concurrent.atomic.AtomicReference

import net.sf.jsqlparser.expression.{Expression, Function}
import net.sf.jsqlparser.statement.select.{PlainSelect, SelectItem}

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * One aggregate of every grouping key, reused by each grouping set.
 *
 * The finest group is memoized and each coarser set merges it: sums and present counts add, min
 * and max fold, and an average divides that merged sum by that merged present count. A count of no
 * rows is null from the sum, so published counts turn that null into 0. An average turns a present
 * zero count into null before it divides, because a present zero divisor is refused and an empty
 * group is null. An argument that is computed is a column of the input first. `HAVING`, distinct,
 * spread, and anything that is not a plain key or a count, sum, min, max, or average stay on the
 * per-set union.
 */
private[sql] object RollupPass:

  def attempt(
      plain: PlainSelect,
      scoped: SqlConvert.Frame,
      keyed: SqlConvert.Frame,
      ordinals: List[Int],
      resolved: List[Expression],
      sets: List[List[Int]],
  ): Option[SqlConvert.Prepared] =
    if sets.sizeIs < 2 || Option(plain.getHaving).isDefined then None
    else
      val found = computed(plain, keyed)
      read(plain, found, ordinals, resolved).flatMap { items =>
        checked(found.frame, ordinals, resolved, sets, items).map { ready =>
          assemble(plain, scoped, found.frame, ordinals, sets, ready)
        }
      }

  /** The input with a column for each computed argument, and the ordinals of those columns. */
  private final case class Sources(frame: SqlConvert.Frame, placed: Vector[(Expression, Int)]):
    def of(expr: Expression): Option[Int] =
      SqlConvert
        .plainColumn(expr, frame)
        .orElse(placed.collectFirst {
          case (other, at) if SqlConvert.sameExpression(expr, other, frame) => at
        })

  private def computed(plain: PlainSelect, keyed: SqlConvert.Frame): Sources =
    SqlConvert.itemsOf(plain).foldLeft(Sources(keyed, Vector.empty)) { (found, item) =>
      argument(item).filter(found.of(_).isEmpty) match
        case None => found
        case Some(expr) =>
          val (next, at) = SqlExpr.side(expr, found.frame)
          Sources(next, found.placed :+ (expr, at))
    }

  private def argument(item: SelectItem[?]): Option[Expression] = item.getExpression match
    case function: Function if !groupingName(function) =>
      SqlConvert.aggregate(item) match
        case Some(SqlConvert.Aggregate.Present(expr)) => Some(expr)
        case Some(SqlConvert.Aggregate.Of(_, expr)) => Some(expr)
        case Some(SqlConvert.Aggregate.Avg(expr)) => Some(expr)
        case _ => None
    case _ => None

  private enum Item:
    case Key(index: Int, text: String, flag: Boolean)
    case Grouping(args: Vector[Int], text: String, flag: Boolean)
    case Star(text: String, flag: Boolean)
    case Present(src: Int, text: String, flag: Boolean)
    case Total(src: Int, text: String, flag: Boolean)
    case Lowest(src: Int, text: String, flag: Boolean)
    case Highest(src: Int, text: String, flag: Boolean)
    case Mean(src: Int, decimal: Boolean, text: String, flag: Boolean)

    def label: String = this match
      case Key(_, text, _) => text
      case Grouping(_, text, _) => text
      case Star(text, _) => text
      case Present(_, text, _) => text
      case Total(_, text, _) => text
      case Lowest(_, text, _) => text
      case Highest(_, text, _) => text
      case Mean(_, _, text, _) => text

    def explicit: Boolean = this match
      case Key(_, _, flag) => flag
      case Grouping(_, _, flag) => flag
      case Star(_, flag) => flag
      case Present(_, _, flag) => flag
      case Total(_, _, flag) => flag
      case Lowest(_, _, flag) => flag
      case Highest(_, _, flag) => flag
      case Mean(_, _, _, flag) => flag

    def renamed(text: String): Item = this match
      case Key(index, _, flag) => Key(index, text, flag)
      case Grouping(args, _, flag) => Grouping(args, text, flag)
      case Star(_, flag) => Star(text, flag)
      case Present(src, _, flag) => Present(src, text, flag)
      case Total(src, _, flag) => Total(src, text, flag)
      case Lowest(src, _, flag) => Lowest(src, text, flag)
      case Highest(src, _, flag) => Highest(src, text, flag)
      case Mean(src, decimal, _, flag) => Mean(src, decimal, text, flag)

  private enum Need:
    case Star
    case Present(src: Int)
    case Total(src: Int)
    case Lowest(src: Int)
    case Highest(src: Int)

  private final case class Ready(items: Vector[Item], measures: Vector[Measure])

  /** Columns of one aggregate. `star` is `count(*)`; the maps are source ordinal to column. */
  private final case class Placed(
      star: Int,
      present: Map[Int, Int],
      sum: Map[Int, Int],
      min: Map[Int, Int],
      max: Map[Int, Int],
      keys: Map[Int, Int],
  )

  private final case class Acc(
      items: Vector[Item],
      used: Set[Int],
      measures: Vector[Measure],
      avgs: Int,
      ok: Boolean,
  )

  private def read(
      plain: PlainSelect,
      sources: Sources,
      ordinals: List[Int],
      resolved: List[Expression],
  ): Option[Vector[Item]] =
    val start = Acc(Vector.empty, Set.empty, Vector.empty, 0, true)
    val done = SqlConvert.itemsOf(plain).foldLeft(start) { (acc, item) =>
      if acc.ok then readItem(item, sources, ordinals, resolved, acc) else acc
    }
    if done.ok && done.used == ordinals.indices.toSet then Some(uniquify(done.items)) else None

  private def readItem(
      item: SelectItem[?],
      sources: Sources,
      ordinals: List[Int],
      resolved: List[Expression],
      acc: Acc,
  ): Acc =
    SqlConvert.unwrap(SqlConvert.expressionOf(item)) match
      case function: Function if groupingName(function) =>
        if function.isDistinct || function.isUnique then acc.copy(ok = false)
        else
          groupingArgs(function, sources.frame, ordinals, resolved) match
            case None => acc.copy(ok = false)
            case Some(args) =>
              val (label, explicit) = named(item, "grouping")
              acc.copy(items = acc.items :+ Item.Grouping(args, label, explicit))
      case _ =>
        keyIndex(SqlConvert.expressionOf(item), sources.frame, ordinals, resolved) match
          case Some(index) if acc.used.contains(index) => acc.copy(ok = false)
          case Some(index) =>
            keyItem(item, sources.frame, ordinals, index) match
              case None => acc.copy(ok = false)
              case Some(built) =>
                acc.copy(items = acc.items :+ built, used = acc.used + index)
          case None =>
            aggregateItem(item, sources, acc)

  private def aggregateItem(item: SelectItem[?], sources: Sources, acc: Acc): Acc =
    SqlConvert.aggregate(item) match
      case Some(SqlConvert.Aggregate.Count) =>
        val (label, explicit) = named(item, "count")
        acc.copy(items = acc.items :+ Item.Star(label, explicit))
      case Some(SqlConvert.Aggregate.Present(expr)) =>
        columnItem(item, expr, sources, acc, "count", Item.Present.apply)
      case Some(SqlConvert.Aggregate.Of("sum", expr)) =>
        measureItem(item, expr, sources, acc, Measure.Sum.apply, Item.Total.apply)
      case Some(SqlConvert.Aggregate.Of("min", expr)) =>
        measureItem(item, expr, sources, acc, Measure.Min.apply, Item.Lowest.apply)
      case Some(SqlConvert.Aggregate.Of("max", expr)) =>
        measureItem(item, expr, sources, acc, Measure.Max.apply, Item.Highest.apply)
      case Some(SqlConvert.Aggregate.Avg(expr)) =>
        avgItem(item, expr, sources, acc)
      case Some(_) => acc.copy(ok = false)
      case None => acc.copy(ok = false)

  private def columnItem(
      item: SelectItem[?],
      expr: Expression,
      sources: Sources,
      acc: Acc,
      stem: String,
      build: (Int, String, Boolean) => Item,
  ): Acc =
    sources.of(expr) match
      case Some(src) =>
        val (label, explicit) = named(item, stem)
        acc.copy(items = acc.items :+ build(src, label, explicit))
      case None => acc.copy(ok = false)

  private def measureItem(
      item: SelectItem[?],
      expr: Expression,
      sources: Sources,
      acc: Acc,
      measure: Int => Measure,
      build: (Int, String, Boolean) => Item,
  ): Acc =
    sources.of(expr) match
      case Some(src) =>
        val built = measure(src)
        val (label, explicit) = named(item, fieldLabel(acc.measures, built))
        acc.copy(
          items = acc.items :+ build(src, label, explicit),
          measures = append(acc.measures, built),
        )
      case None => acc.copy(ok = false)

  private def avgItem(
      item: SelectItem[?],
      expr: Expression,
      sources: Sources,
      acc: Acc,
  ): Acc =
    sources.of(expr) match
      case Some(src) =>
        decimalAvg(sources.frame, src) match
          case None => acc.copy(ok = false)
          case Some(decimal) =>
            val stem = if acc.avgs == 0 then "avg" else s"avg${acc.avgs + 1}"
            val (label, explicit) = named(item, stem)
            acc.copy(
              items = acc.items :+ Item.Mean(src, decimal, label, explicit),
              measures = append(append(acc.measures, Measure.Sum(src)), Measure.Present(src)),
              avgs = acc.avgs + 1,
            )
      case None => acc.copy(ok = false)

  /** A grouped decimal average divides the exact sum. An int64 average keeps the split sum. */
  private def decimalAvg(keyed: SqlConvert.Frame, src: Int): Option[Boolean] =
    SqlConvert.kindAt(keyed, src) match
      case ColumnKind.Decimal(_, _) => Some(true)
      case ColumnKind.Int32 | ColumnKind.Float32 | ColumnKind.Float64 => Some(false)
      case ColumnKind.Int64 | ColumnKind.Bool | ColumnKind.Utf8 | ColumnKind.Date |
          ColumnKind.Timestamp | ColumnKind.Time | ColumnKind.Binary | ColumnKind.Uuid |
          ColumnKind.Unsupported(_) | _: ColumnKind.Nested =>
        None

  private def keyItem(
      item: SelectItem[?],
      keyed: SqlConvert.Frame,
      ordinals: List[Int],
      index: Int,
  ): Option[Item] =
    ordinals.lift(index).flatMap { ordinal =>
      SqlConvert.schema(keyed).lift(ordinal).map { field =>
        val explicit = SqlGroup.aliasOf(item).isDefined
        val label = SqlGroup.aliasOf(item).getOrElse(field.name)
        Item.Key(index, label, explicit)
      }
    }

  private def named(item: SelectItem[?], stem: String): (String, Boolean) =
    SqlGroup.aliasOf(item) match
      case Some(alias) => (alias, true)
      case None => (stem, false)

  private def groupingName(function: Function): Boolean =
    Option(function.getName).exists(_.equalsIgnoreCase("grouping"))

  private def groupingArgs(
      function: Function,
      keyed: SqlConvert.Frame,
      ordinals: List[Int],
      resolved: List[Expression],
  ): Option[Vector[Int]] =
    val args = SqlConvert.arguments(function)
    if args.isEmpty || args.sizeIs > 63 then None
    else
      args.foldLeft(Option(Vector.empty[Int])) { (acc, arg) =>
        acc.flatMap { found =>
          keyIndex(arg, keyed, ordinals, resolved).map(index => found :+ index)
        }
      }

  private def keyIndex(
      expr: Expression,
      keyed: SqlConvert.Frame,
      ordinals: List[Int],
      resolved: List[Expression],
  ): Option[Int] =
    val hits = resolved.zipWithIndex.collect {
      case (keyExpr, index) if ordinals.lift(index).exists { ordinal =>
            SqlConvert.selectsKey(expr, ordinal, keyExpr, keyed)
          } =>
        index
    }
    hits match
      case index :: Nil => Some(index)
      case Nil | _ :: _ => None

  private def uniquify(items: Vector[Item]): Vector[Item] =
    val spec = items.zipWithIndex.map((item, index) => (index, item.label))
    val explicit =
      items.zipWithIndex.collect { case (item, index) if item.explicit => index }.toSet
    val labels = SqlConvert.uniqueNames(spec, explicit).map(_._2)
    items.zip(labels).map((item, label) => item.renamed(label))

  private def checked(
      keyed: SqlConvert.Frame,
      ordinals: List[Int],
      resolved: List[Expression],
      sets: List[List[Int]],
      items: Vector[Item],
  ): Option[Ready] =
    val plainKeys = resolved.zip(ordinals).forall { (expr, ordinal) =>
      SqlConvert.plainColumn(expr, keyed).contains(ordinal)
    }
    val inRange = sets.forall(_.forall(index => index >= 0 && index < ordinals.size))
    if !plainKeys || !inRange || ordinals.distinct.size != ordinals.size then None
    else if !items.exists(aggregate) then None
    else
      val measures = measuresOf(items)
      val fields = SqlConvert.fieldsOf(keyed.rows)
      val keys = ordinals.toVector
      GroupShape.output(fields, keys, measures) match
        case None => None
        case Some(_) if GroupShape.kernel(fields, keys, measures).isDefined => None
        case Some(shape) if !distinctNames(shape) => None
        case Some(shape) if !coarseOk(shape, ordinals, sets, items) => None
        case Some(_) => Some(Ready(items, measures))

  private def aggregate(item: Item): Boolean = item match
    case Item.Star(_, _) | Item.Present(_, _, _) | Item.Total(_, _, _) | Item.Lowest(_, _, _) |
        Item.Highest(_, _, _) | Item.Mean(_, _, _, _) =>
      true
    case Item.Key(_, _, _) | Item.Grouping(_, _, _) => false

  private def coarseOk(
      shape: Vector[ColumnField],
      ordinals: List[Int],
      sets: List[List[Int]],
      items: Vector[Item],
  ): Boolean =
    val basis = placed(ordinals.size, measuresOf(items), Map.empty)
    sets.forall { set =>
      if full(ordinals, set) then true
      else
        val tags = coarseNeeds(items)
        val keys = set.sorted.toVector
        val measures = tags.map(tag => needMeasure(tag, basis))
        GroupShape.output(shape, keys, measures) match
          case None => false
          case Some(_) if keys.nonEmpty && GroupShape.kernel(shape, keys, measures).isDefined =>
            false
          case Some(out) => distinctNames(out)
    }

  private def distinctNames(fields: Vector[ColumnField]): Boolean =
    fields.map(_.name).distinct.size == fields.size

  private def full(ordinals: List[Int], set: List[Int]): Boolean =
    set.toSet == ordinals.indices.toSet

  private def assemble(
      plain: PlainSelect,
      scoped: SqlConvert.Frame,
      keyed: SqlConvert.Frame,
      ordinals: List[Int],
      sets: List[List[Int]],
      ready: Ready,
  ): SqlConvert.Prepared =
    val fields = SqlConvert.fieldsOf(keyed.rows)
    val basis = SqlRel.group(keyed.rows, ordinals.toVector, ready.measures)
    val shape = GroupShape.output(fields, ordinals.toVector, ready.measures).getOrElse(missing())
    val memo = new Memo(basis, shape)
    val columns = placed(ordinals.size, ready.measures, keyColumns(ordinals.indices.toVector))
    val arms = sets.map(set => arm(keyed, ordinals, ready.items, memo, columns, set))
    arms match
      case Nil => SqlConvert.unsupported(plain)
      case first :: rest =>
        val out = SqlConvert.fieldsOf(first)
        val combined = rest.foldLeft(first) { (left, right) =>
          if !Schema.same(SqlConvert.fieldsOf(right), out) then
            throw ScarletFailure.user("grouping set columns disagree")
          left.union(right)
        }
        SqlConvert.Prepared.Rows(
          combined,
          SqlConvert.identitySpec(out),
          SqlConvert.Origin.Grouped(scoped),
        )

  private def keyColumns(indices: Vector[Int]): Map[Int, Int] =
    indices.zipWithIndex.map((key, at) => key -> at).toMap

  private def arm(
      keyed: SqlConvert.Frame,
      ordinals: List[Int],
      items: Vector[Item],
      memo: Memo,
      basis: Placed,
      set: List[Int],
  ): Dataset[Row] =
    val scanned = Dataset.fromSource(memo)
    if full(ordinals, set) then
      project(keyed, ordinals, items, frameOf(scanned), set, basis, false)
    else
      val ordered = set.sorted.toVector
      val tags = coarseNeeds(items)
      val grouped = SqlRel.group(scanned, ordered, tags.map(tag => needMeasure(tag, basis)))
      val columns = coarsePlaced(ordered, tags)
      project(keyed, ordinals, items, frameOf(grouped), set, columns, true)

  private def coarsePlaced(ordered: Vector[Int], tags: Vector[Need]): Placed =
    val start = ordered.size + 1
    val at = tags.zipWithIndex.map((tag, index) => tag -> (start + index))
    def column(want: Need => Boolean): Map[Int, Int] =
      at.collect {
        case (Need.Present(src), ordinal) if want(Need.Present(src)) => src -> ordinal
        case (Need.Total(src), ordinal) if want(Need.Total(src)) => src -> ordinal
        case (Need.Lowest(src), ordinal) if want(Need.Lowest(src)) => src -> ordinal
        case (Need.Highest(src), ordinal) if want(Need.Highest(src)) => src -> ordinal
      }.toMap
    Placed(
      at.collectFirst { case (Need.Star, ordinal) => ordinal }.getOrElse(-1),
      column {
        case Need.Present(_) => true
        case Need.Star | Need.Total(_) | Need.Lowest(_) | Need.Highest(_) => false
      },
      column {
        case Need.Total(_) => true
        case Need.Star | Need.Present(_) | Need.Lowest(_) | Need.Highest(_) => false
      },
      column {
        case Need.Lowest(_) => true
        case Need.Star | Need.Present(_) | Need.Total(_) | Need.Highest(_) => false
      },
      column {
        case Need.Highest(_) => true
        case Need.Star | Need.Present(_) | Need.Total(_) | Need.Lowest(_) => false
      },
      ordered.zipWithIndex.map((key, index) => key -> index).toMap,
    )

  private def project(
      keyed: SqlConvert.Frame,
      ordinals: List[Int],
      items: Vector[Item],
      start: SqlConvert.Frame,
      set: List[Int],
      placed: Placed,
      coalesce: Boolean,
  ): Dataset[Row] =
    val kept = set.toSet
    val (ready, spec) = items.foldLeft((start, Vector.empty[(Int, String)])) {
      case ((current, spec), item) =>
        val (next, ordinal) = bindItem(keyed, ordinals, current, item, kept, placed, coalesce)
        (next, spec :+ (ordinal, item.label))
    }
    SqlRel.project(ready.rows, spec)

  private def bindItem(
      keyed: SqlConvert.Frame,
      ordinals: List[Int],
      current: SqlConvert.Frame,
      item: Item,
      kept: Set[Int],
      placed: Placed,
      coalesce: Boolean,
  ): (SqlConvert.Frame, Int) = item match
    case Item.Key(index, _, _) if kept.contains(index) =>
      (current, placed.keys.getOrElse(index, missing()))
    case Item.Key(index, _, _) =>
      val ordinal = ordinals.lift(index).getOrElse(missing())
      SqlGroupingSets.nullColumn(current, SqlConvert.kindAt(keyed, ordinal))
    case Item.Grouping(args, _, _) =>
      current.bind(ColumnExpr.Lit(SqlExpr.intLiteral(groupingMask(args, kept))))
    case Item.Star(_, _) =>
      countAt(current, placed.star, coalesce)
    case Item.Present(src, _, _) =>
      countAt(current, placed.present.getOrElse(src, missing()), coalesce)
    case Item.Total(src, _, _) =>
      (current, placed.sum.getOrElse(src, missing()))
    case Item.Lowest(src, _, _) =>
      (current, placed.min.getOrElse(src, missing()))
    case Item.Highest(src, _, _) =>
      (current, placed.max.getOrElse(src, missing()))
    case Item.Mean(src, decimal, _, _) =>
      val sumAt = placed.sum.getOrElse(src, missing())
      val presentAt = placed.present.getOrElse(src, missing())
      val (safeFrame, safe) = nullIfZero(current, presentAt)
      if decimal then safeFrame.bind(ColumnExpr.Mean(sumAt, safe))
      else floatDiv(safeFrame, sumAt, safe)

  private def countAt(frame: SqlConvert.Frame, ordinal: Int, coalesce: Boolean): (
      SqlConvert.Frame,
      Int,
  ) =
    if coalesce then coalesceZero(frame, ordinal) else (frame, ordinal)

  /** A sum of no partial counts is null. `count` of an empty input is 0. */
  private def coalesceZero(frame: SqlConvert.Frame, ordinal: Int): (SqlConvert.Frame, Int) =
    val (flagged, flag) = frame.bind(ColumnExpr.IsNull(ordinal))
    val (zeroed, zero) = flagged.bind(ColumnExpr.Lit(ColumnLiteral.Int64(0L)))
    zeroed.bind(ColumnExpr.Case(flag, Some(zero), Some(ordinal)))

  /** A present zero count becomes null so the quotient stays null instead of refusing. */
  private def nullIfZero(frame: SqlConvert.Frame, ordinal: Int): (SqlConvert.Frame, Int) =
    val (zeroed, zero) = frame.bind(ColumnExpr.Lit(ColumnLiteral.Int64(0L)))
    val (compared, eq) = zeroed.bind(ColumnExpr.Compare(CompareOp.Eq, ordinal, zero))
    compared.bind(ColumnExpr.Case(eq, None, Some(ordinal)))

  private def floatDiv(frame: SqlConvert.Frame, left: Int, right: Int): (SqlConvert.Frame, Int) =
    val (castLeft, leftAt) = frame.bind(ColumnExpr.Cast(left, ColumnKind.Float64))
    val (castRight, rightAt) = castLeft.bind(ColumnExpr.Cast(right, ColumnKind.Float64))
    castRight.bind(ColumnExpr.Div(leftAt, rightAt))

  private def groupingMask(args: Vector[Int], kept: Set[Int]): Long =
    args.zipWithIndex.foldLeft(0L) { case (mask, (index, at)) =>
      if kept.contains(index) then mask else mask | (1L << (args.size - 1 - at))
    }

  private def frameOf(rows: Dataset[Row]): SqlConvert.Frame =
    val fields = SqlConvert.fieldsOf(rows)
    SqlConvert.Frame(rows, fields.size, fields.map(_.name).toSet, Map.empty[String, Dataset[Row]])

  private def placed(keyCount: Int, measures: Vector[Measure], keys: Map[Int, Int]): Placed =
    val found = measures.zipWithIndex.foldLeft(
      Placed(keyCount, Map.empty, Map.empty, Map.empty, Map.empty, keys),
    ) { case (acc, (measure, index)) =>
      val at = keyCount + 1 + index
      measure match
        case Measure.Sum(src) => acc.copy(sum = acc.sum.updated(src, at))
        case Measure.Min(src) => acc.copy(min = acc.min.updated(src, at))
        case Measure.Max(src) => acc.copy(max = acc.max.updated(src, at))
        case Measure.Present(src) => acc.copy(present = acc.present.updated(src, at))
        case Measure.Distinct(_) | Measure.StdDev(_, _) | Measure.Variance(_, _) |
            Measure.Pick(_, _, _) =>
          missing()
    }
    found

  private def measuresOf(items: Vector[Item]): Vector[Measure] =
    items.foldLeft(Vector.empty[Measure]) { (acc, item) =>
      val extra = item match
        case Item.Present(src, _, _) => Vector(Measure.Present(src))
        case Item.Total(src, _, _) => Vector(Measure.Sum(src))
        case Item.Lowest(src, _, _) => Vector(Measure.Min(src))
        case Item.Highest(src, _, _) => Vector(Measure.Max(src))
        case Item.Mean(src, _, _, _) => Vector(Measure.Sum(src), Measure.Present(src))
        case Item.Key(_, _, _) | Item.Grouping(_, _, _) | Item.Star(_, _) =>
          Vector.empty[Measure]
      extra.foldLeft(acc)((have, measure) => append(have, measure))
    }

  private def append(measures: Vector[Measure], measure: Measure): Vector[Measure] =
    if measures.exists(same(_, measure)) then measures else measures :+ measure

  private def same(left: Measure, right: Measure): Boolean = (left, right) match
    case (Measure.Sum(a), Measure.Sum(b)) => a == b
    case (Measure.Min(a), Measure.Min(b)) => a == b
    case (Measure.Max(a), Measure.Max(b)) => a == b
    case (Measure.Present(a), Measure.Present(b)) => a == b
    case (Measure.Distinct(a), Measure.Distinct(b)) => a == b
    case (Measure.StdDev(a, leftSample), Measure.StdDev(b, rightSample)) =>
      a == b && leftSample == rightSample
    case (Measure.Variance(a, leftSample), Measure.Variance(b, rightSample)) =>
      a == b && leftSample == rightSample
    case (Measure.Pick(a, leftHow, leftFilter), Measure.Pick(b, rightHow, rightFilter)) =>
      a == b && leftHow == rightHow && leftFilter == rightFilter
    case (
          Measure.Sum(_) | Measure.Min(_) | Measure.Max(_) | Measure.Present(_) |
          Measure.Distinct(_) | Measure.StdDev(_, _) | Measure.Variance(_, _) |
          Measure.Pick(_, _, _),
          _,
        ) =>
      false

  private def fieldLabel(measures: Vector[Measure], measure: Measure): String =
    val index = measures.indexWhere(same(_, measure)) match
      case -1 => measures.size
      case at => at
    val stem = SqlGroup.baseOf(measure)
    val earlier = measures.take(index).count(other => SqlGroup.baseOf(other) == stem)
    if earlier == 0 then stem else s"$stem${earlier + 1}"

  private def coarseNeeds(items: Vector[Item]): Vector[Need] =
    items.foldLeft(Vector.empty[Need]) { (acc, item) =>
      val extra = item match
        case Item.Star(_, _) => Vector(Need.Star)
        case Item.Present(src, _, _) => Vector(Need.Present(src))
        case Item.Total(src, _, _) => Vector(Need.Total(src))
        case Item.Lowest(src, _, _) => Vector(Need.Lowest(src))
        case Item.Highest(src, _, _) => Vector(Need.Highest(src))
        case Item.Mean(src, _, _, _) => Vector(Need.Total(src), Need.Present(src))
        case Item.Key(_, _, _) | Item.Grouping(_, _, _) => Vector.empty[Need]
      extra.foldLeft(acc)((have, need) =>
        if have.exists(sameNeed(_, need)) then have else have :+ need,
      )
    }

  private def sameNeed(left: Need, right: Need): Boolean = (left, right) match
    case (Need.Star, Need.Star) => true
    case (Need.Present(a), Need.Present(b)) => a == b
    case (Need.Total(a), Need.Total(b)) => a == b
    case (Need.Lowest(a), Need.Lowest(b)) => a == b
    case (Need.Highest(a), Need.Highest(b)) => a == b
    case (Need.Star | Need.Present(_) | Need.Total(_) | Need.Lowest(_) | Need.Highest(_), _) =>
      false

  private def needMeasure(need: Need, basis: Placed): Measure = need match
    case Need.Star => Measure.Sum(basis.star)
    case Need.Present(src) => Measure.Sum(basis.present.getOrElse(src, missing()))
    case Need.Total(src) => Measure.Sum(basis.sum.getOrElse(src, missing()))
    case Need.Lowest(src) => Measure.Min(basis.min.getOrElse(src, missing()))
    case Need.Highest(src) => Measure.Max(basis.max.getOrElse(src, missing()))

  private def missing(): Nothing =
    throw ScarletFailure.user("a rollup column is missing")

  /**
   * The finest aggregate, loaded on the first scan and reused by every grouping set. Planning does
   * not scan: `EXPLAIN` never calls [[scan]].
   */
  private final class Memo(basis: Dataset[Row], fields: Vector[ColumnField]) extends TableSource:
    def schema: Vector[ColumnField] = fields

    private val cached = new AtomicReference[Option[Vector[WideInput]]](None)

    def scan(projection: Option[Seq[String]], limit: Option[Long]): ColumnarCursor =
      val _ = limit
      val inputs = load()
      val chosen = projection match
        case None => inputs
        case Some(names) =>
          names.iterator.map { name =>
            val at = fields.indexWhere(_.name == name)
            if at < 0 then throw ScarletFailure.user(s"unknown column $name")
            else inputs.lift(at).getOrElse(throw ScarletFailure.user("a rollup column is missing"))
          }.toVector
      if chosen.isEmpty then throw ScarletFailure.user("a rollup memo has no columns")
      else ColumnarCursor.of(Vector(ColumnarBatch.ofInputs(chosen)))

    private def load(): Vector[WideInput] = cached.get() match
      case Some(found) => found
      case None =>
        synchronized {
          cached.get() match
            case Some(found) => found
            case None =>
              val loaded = read()
              cached.set(Some(loaded))
              loaded
        }

    private def read(): Vector[WideInput] =
      val wide = ExecutionService.get.executeWideInputs(DatasetPlans.plan(basis)) match
        case Some(found) => found
        case None => fromRows(basis.collect())
      if wide.size == fields.size then wide
      else throw ScarletFailure.user("a rollup memo changed width")

    private def fromRows(rows: Iterable[Row]): Vector[WideInput] =
      fields.zipWithIndex.map { (field, ordinal) =>
        val cells = rows.iterator.map { row =>
          row.cells.lift(ordinal).getOrElse(Cell.Null)
        }.toVector
        WideInput.ofCells(field, cells)
      }

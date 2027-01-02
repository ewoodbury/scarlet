package com.ewoodbury.scarlet.execution

import java.util.concurrent.atomic.AtomicLong

import com.ewoodbury.scarlet.columnar.internal.NarrowPipeline.Step
import com.ewoodbury.scarlet.core.internal.*
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

/**
 * Groups a large input by its join keys before it is joined with small tables.
 *
 * Sales by the state of a store need one sum for each store, and then a few rows to join and to
 * group by state. Without this, every sale is joined and its state is looked up as a group key.
 * The large input, the core, is grouped by the columns the joins above it compare and by the group
 * keys it holds. A core row and the group it is in meet the same rows of the small tables, as
 * often, so the group above adds the partial results.
 *
 * A measure may be a `CASE` that asks only about the small tables, as in the sum of the sales of
 * each weekday. Its arms are summed first and the `CASE` picks one of the sums.
 *
 * Used only when the core is estimated to repeat its keys, and when the joins drop few of its
 * rows: a join that drops many is part of the core, so its filter still reaches the scan. Only
 * measures whose partial results add up exactly are split; a float sum depends on its order, so it
 * stays.
 */
private[execution] object GroupBelowLookup:

  /** The core must hold this many rows for each group of it, or fewer when a text key is saved. */
  private inline val MinRepeat = 8.0
  private inline val MinTextRepeat = 2.5

  /** A core smaller than this is joined as it is. */
  private inline val MinRows = 4096.0
  private inline val MaxGroups = 1048576.0

  /** A join that is estimated to keep less than this share of its rows is part of the core. */
  private inline val MinKept = 0.5
  private inline val MaxLookups = 6

  /** Columns are numbered by side: the core, the partial results, then each small table. */
  private inline val Shift = 16
  private inline val Core = 0
  private inline val Partial = 1
  private def id(side: Int, column: Int): Int = (side << Shift) | column
  private def sideOf(id: Int): Int = id >>> Shift

  private final case class Lookup(table: PhysicalOp, key: Int, tableKey: Int, kind: WideJoinKind)

  /** The joins above `core`, lowest first, and what each output column is. */
  private final case class Peeled(core: PhysicalOp, lookups: Vector[Lookup], out: Vector[Expr])

  private val rewrites = new AtomicLong(0L)

  private[execution] def rewritesForTest: Long = rewrites.get()

  def apply(
      child: PhysicalOp,
      keys: Vector[Int],
      measures: Vector[Measure],
      lower: GroupBelowJoin.Lower,
  ): Option[PhysicalOp] =
    if keys.isEmpty then None
    else
      peel(child, MaxLookups).filter(_.lookups.nonEmpty).flatMap { most =>
        // With fewer tables above it the core has fewer keys, and may repeat them more.
        Iterator
          .range(0, most.lookups.size)
          .flatMap(fewer => peel(child, most.lookups.size - fewer))
          .flatMap(peeled => split(child, peeled, keys, measures, lower))
          .nextOption()
      }

  private def peel(op: PhysicalOp, most: Int): Option[Peeled] = op match
    case PhysicalOp.WideProject(child, steps, _) =>
      peel(child, most).flatMap { below =>
        if below.lookups.isEmpty then core(op)
        else
          steps
            .foldLeft(Option(below.out)) {
              case (Some(known), Step.Project(spec)) =>
                all(spec.map((from, _) => known.lift(from)))
              case (Some(known), Step.Compute(expr, _)) =>
                val tree = Expr.of(expr)
                Option.when(Expr.within(tree, known.size))(
                  known :+ Expr.substitute(tree, at => known.lift(at).getOrElse(Expr.Col(at))),
                )
              case _ => None
            }
            .map(out => below.copy(out = out))
            .orElse(core(op))
      }
    case PhysicalOp.WideJoin(left, table, leftKey, tableKey, kind, others)
        if most > 0 && !kind.outer && others.isEmpty && keeps(op, left, table) =>
      val found = for
        below <- peel(left, most - 1)
        fields <- WideLowering.fieldsOf(table)
        key <- below.out.lift(leftKey).collect { case Expr.Col(at) => at }
      yield
        val side = Partial + 1 + below.lookups.size
        val columns = fields.indices.filter(_ != tableKey).map(at => Expr.Col(id(side, at)))
        Peeled(
          below.core,
          below.lookups :+ Lookup(table, key, tableKey, kind),
          below.out ++ columns,
        )
      found.orElse(core(op))
    case _ => core(op)

  private def core(op: PhysicalOp): Option[Peeled] =
    WideLowering
      .fieldsOf(op)
      .filter(_.size < (1 << Shift))
      .map(fields => Peeled(op, Vector.empty, fields.indices.map(Expr.Col(_)).toVector))

  /** True when `table` is small, and most rows of `left` have a match in it. */
  private def keeps(join: PhysicalOp, left: PhysicalOp, table: PhysicalOp): Boolean =
    val found = for
      joined <- RowEstimate.of(join)
      large <- RowEstimate.of(left)
      small <- RowEstimate.of(table)
    yield joined.rows >= MinKept * large.rows && small.rows <= large.rows
    found.getOrElse(false)

  private def split(
      child: PhysicalOp,
      peeled: Peeled,
      keys: Vector[Int],
      measures: Vector[Measure],
      lower: GroupBelowJoin.Lower,
  ): Option[PhysicalOp] =
    for
      childFields <- WideLowering.fieldsOf(child)
      coreFields <- WideLowering.fieldsOf(peeled.core)
      groupKeys <- all(keys.map(peeled.out.lift))
      if groupKeys.forall(plain)
      held = (peeled.lookups.map(_.key) ++ groupKeys.flatMap(Expr.columns)).distinct
        .filter(sideOf(_) == Core)
      if held.nonEmpty && held.forall(at => coreFields.lift(at).exists(f => whole(f.kind)))
      if repeats(
        peeled.core,
        held,
        if textKey(childFields, keys) then MinTextRepeat else MinRepeat,
      )
      sources <- all(measures.map(measure => peeled.out.lift(measure.source)))
      cut = new Cut(coreFields, held.toSet, bounded(peeled.core, coreFields))
      finals <- all(measures.zip(sources).map(cut.split(_, _)))
      parts = cut.parts
      spec = held.map(at => Expr.Col(at)) ++ parts.map(_._2)
      input <- lower.project(peeled.core, spec.zipWithIndex.map((expr, i) => (expr, s"c$i")))
      inner = parts.zipWithIndex.map { case ((measure, _), i) =>
        measure.moved(_ => held.size + i)
      }
      grouped <- lower.group(input, held.indices.toVector, inner)
      made <- WideLowering.fieldsOf(grouped)
      // The keys, the count, then one column for each partial measure. Another shape is not ours.
      if made.size == held.size + 1 + inner.size
      (joined, layout) <- joinAgain(grouped, held, inner.size, peeled.lookups)
      written = (groupKeys :+ Expr.Col(id(Partial, 0))) ++ finals
      moved <- all(written.map(Expr.moved(_, at => Some(layout.indexOf(at)).filter(_ >= 0))))
      ready <- lower.project(joined, moved.zipWithIndex.map((expr, i) => (expr, s"m$i")))
      again = Measure.Sum(keys.size) +: measures.zipWithIndex.map((measure, i) =>
        added(measure, keys.size + 1 + i),
      )
      total <- lower.group(ready, keys.indices.toVector, again)
      out <- GroupShape.output(childFields, keys, measures)
      // The group's own row count is dropped: the first sum is the count of joined rows.
      picks = (keys.indices ++ (keys.size + 1 until keys.size + 2 + measures.size)).toVector
      done <- lower.project(
        total,
        picks.zip(out).map((from, field) => (Expr.Col(from), field.name)),
      )
      fields <- WideLowering.fieldsOf(done)
      if Schema.same(fields, out)
    yield
      val _ = rewrites.incrementAndGet()
      done

  /** True when the core has many rows for each value of the columns `held`. */
  private def repeats(core: PhysicalOp, held: Vector[Int], least: Double): Boolean =
    RowEstimate.of(core).exists { found =>
      val groups = held.map(at => RowEstimate.left(found.column(at))).product
      found.rows >= MinRows && groups <= MaxGroups && groups * least <= found.rows
    }

  private def textKey(fields: Vector[ColumnField], keys: Vector[Int]): Boolean =
    keys.exists(key => fields.lift(key).exists(_.kind == ColumnKind.Utf8))

  /** Joins the groups with each table, and says which column each output column is. */
  private def joinAgain(
      grouped: PhysicalOp,
      held: Vector[Int],
      parts: Int,
      lookups: Vector[Lookup],
  ): Option[(PhysicalOp, Vector[Int])] =
    val start = held ++ (0 to parts).map(id(Partial, _))
    lookups.zipWithIndex.foldLeft(Option((grouped, start))) {
      case (Some((op, layout)), (lookup, i)) =>
        for
          key <- Some(layout.indexOf(lookup.key)).filter(_ >= 0)
          fields <- WideLowering.fieldsOf(lookup.table)
        yield
          val columns =
            fields.indices.filter(_ != lookup.tableKey).map(id(Partial + 1 + i, _))
          (
            PhysicalOp.WideJoin(op, lookup.table, key, lookup.tableKey, lookup.kind),
            layout ++ columns,
          )
      case (None, _) => None
    }

  /** Collects the partial measures of the core while it splits the measures of the group. */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private final class Cut(core: Vector[ColumnField], keys: Set[Int], bounded: Int => Boolean):
    private var found = Vector.empty[(Measure, Expr)]

    /** Each measure, and what it reads from a row of the core. */
    def parts: Vector[(Measure, Expr)] = found

    /** What `measure`'s second step reads, for the source `expr`. */
    def split(measure: Measure, expr: Expr): Option[Expr] =
      if !plain(expr) then None
      else
        measure match
          case Measure.Sum(_) | Measure.Present(_) | Measure.Min(_) | Measure.Max(_) =>
            step(measure, expr)
          case Measure.Distinct(_) | Measure.StdDev(_, _) | Measure.Variance(_, _) => None

    private def step(measure: Measure, expr: Expr): Option[Expr] =
      val read = Expr.columns(expr)
      if read.nonEmpty && read.forall(sideOf(_) == Core) && quiet(expr, core, bounded) then
        Expr.kind(expr, core).filter(adds(measure, _)).map(_ => part(measure, expr))
      else
        expr match
          case Expr.Call(ColumnExpr.Case(condition, thenArm, elseArm), args) =>
            for
              asked <- args.lift(condition)
              if Expr.columns(asked).forall(at => sideOf(at) != Core || keys.contains(at))
              yes <- arm(measure, thenArm.flatMap(args.lift))
              no <- arm(measure, elseArm.flatMap(args.lift))
            yield choose(asked, yes, no)
          case _ => None

    /** One arm of a `CASE`. `Some(None)` is a null. */
    private def arm(measure: Measure, expr: Option[Expr]): Option[Option[Expr]] =
      expr.filterNot(nothing) match
        case None =>
          measure match
            case Measure.Present(_) => Some(Some(Expr.lit(ColumnLiteral.Int64(0L))))
            case _ => Some(None)
        case Some(value) =>
          (measure, Expr.literal(value)) match
            case (Measure.Present(_), Some(_)) => Some(Some(Expr.Col(id(Partial, 0))))
            case (Measure.Sum(_), Some(ColumnLiteral.Int32(0) | ColumnLiteral.Int64(0L))) =>
              Some(Some(Expr.lit(ColumnLiteral.Int64(0L))))
            case (Measure.Sum(_), Some(ColumnLiteral.Int32(1) | ColumnLiteral.Int64(1L))) =>
              Some(Some(Expr.Col(id(Partial, 0))))
            case (Measure.Sum(_), Some(ColumnLiteral.Decimal(_, scale, value))) if value == 0 =>
              Some(Some(Expr.lit(ColumnLiteral.Decimal(38, scale, 0))))
            case (_, Some(_)) => None
            case (_, None) => step(measure, value).map(Some(_))

    private def part(measure: Measure, expr: Expr): Expr =
      val one = (measure.moved(_ => 0), expr)
      if !found.contains(one) then found = found :+ one
      Expr.Col(id(Partial, 1 + found.indexOf(one)))

  private def choose(asked: Expr, yes: Option[Expr], no: Option[Expr]): Expr =
    val args = (asked +: yes.toVector) ++ no.toVector
    Expr.Call(ColumnExpr.Case(0, yes.map(_ => 1), no.map(_ => args.size - 1)), args)

  private def nothing(expr: Expr): Boolean = expr match
    case Expr.Call(ColumnExpr.Case(_, None, None), _) => true
    case _ => false

  private def adds(measure: Measure, kind: ColumnKind): Boolean = measure match
    case Measure.Sum(_) =>
      kind match
        case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Decimal(_, _) => true
        case _ => false
    case Measure.Min(_) | Measure.Max(_) => !Expr.floating(kind)
    case Measure.Present(_) => true
    case Measure.Distinct(_) | Measure.StdDev(_, _) | Measure.Variance(_, _) => false

  /** Adds up the partial results of `measure`, held in column `at`. */
  private def added(measure: Measure, at: Int): Measure = measure match
    case Measure.Present(_) => Measure.Sum(at)
    case other => other.moved(_ => at)

  private def plain(expr: Expr): Boolean = !Expr.opaque(expr) && !Expr.userFunction(expr)

  /** True for an expression that cannot throw: here it also sees rows that the joins drop. */
  private def quiet(expr: Expr, fields: Vector[ColumnField], bounded: Int => Boolean): Boolean =
    expr match
      case Expr.Call(_: ColumnExpr.Case | _: ColumnExpr.Half, args) =>
        args.forall(quiet(_, fields, bounded))
      case Expr.Call(ColumnExpr.Cast(_, ColumnKind.Int64), Vector(from)) =>
        Expr.kind(from, fields).contains(ColumnKind.Int32) && quiet(from, fields, bounded)
      case Expr.Call(_: ColumnExpr.Add | _: ColumnExpr.Sub, args) =>
        args.forall(small(_, fields, bounded))
      case Expr.Call(op, args) =>
        JoinGraph.total(Expr.Call(op, Vector.empty)) && args.forall(quiet(_, fields, bounded))
      case other => JoinGraph.total(other)

  /** A column of small numbers, or a `CASE` that gives one or a null. */
  private def small(expr: Expr, fields: Vector[ColumnField], bounded: Int => Boolean): Boolean =
    expr match
      case Expr.Col(at) => bounded(at) || fields.lift(at).exists(field => short(field.kind))
      case Expr.Call(ColumnExpr.Case(_, yes, no), args) =>
        args.forall(quiet(_, fields, bounded)) &&
        (yes ++ no).forall(at => args.lift(at).exists(small(_, fields, bounded)))
      case _ => false

  /** Which columns of the core hold whole numbers so small that the sum of two has a place. */
  private def bounded(core: PhysicalOp, fields: Vector[ColumnField]): Int => Boolean =
    val found = RowEstimate.of(core)
    at =>
      val most = fields.lift(at).map(_.kind) match
        case Some(ColumnKind.Int32) => MaxInt
        case Some(ColumnKind.Int64) => MaxLong
        case _ => 0.0
      found.flatMap(_.column(at).range).exists((low, high) => low > -most && high < most)

  /** Half of what an int holds, and a long that a double has exactly. */
  private inline val MaxInt = 1073741824.0
  private inline val MaxLong = 4503599627370496.0

  /** The sum of two decimals this short has a place for every digit. */
  private def short(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Decimal(precision, scale) => precision <= 15 && scale <= 2
    case _ => false

  private def whole(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Date => true
    case _ => false

  private def all[A](found: Vector[Option[A]]): Option[Vector[A]] =
    if found.forall(_.isDefined) then Some(found.flatten) else None

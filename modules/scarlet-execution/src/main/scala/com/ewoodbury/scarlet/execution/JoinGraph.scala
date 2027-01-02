package com.ewoodbury.scarlet.execution

import scala.annotation.tailrec

import com.ewoodbury.scarlet.core.ColumnField
import com.ewoodbury.scarlet.core.internal.*

/**
 * Picks the order of a tree of inner wide equi-joins.
 *
 * The tree is taken apart into its inputs, the equalities between their columns, and the other
 * filters. Filters and projects between the joins are part of it, so a chain is not cut in two by
 * a computed column. Columns that must be equal form one class: when `a = b` and `b = c`, `a` can
 * join `c` directly. The search is over every connected shape, bushy ones too, and it minimises
 * the rows the joins read and write by [[RowEstimate]]. With more inputs than that can cover, it
 * joins the two parts that give the fewest rows, again and again.
 *
 * A left join may be part of the tree too. Inner joins written above it that read only its left
 * side give the same rows below it, where they leave fewer rows to look up, so its right side is
 * hung: it is joined after all inner inputs. When an inner join or a filter needs a value of the
 * right side, no row without a match can pass, and the left join is an inner one.
 *
 * The result is the written output, column for column. A filter that could throw waits until every
 * input it was written above is joined, so it never sees a row the written order would not show
 * it.
 */
private[execution] object JoinGraph:

  /** Lowers one relation over the sources that are left, and gives back the rest. */
  type Lower = (Rel, Vector[Plan[?]]) => (Option[PhysicalOp], Vector[Plan[?]])

  /** An input column, numbered across the whole graph. */
  private inline val Shift = 16
  private def global(leaf: Int, column: Int): Int = (leaf << Shift) | column
  private def leafOf(id: Int): Int = id >>> Shift
  private def columnOf(id: Int): Int = id & 0xffff

  /** Above this many inputs the exhaustive search takes too long, and a greedy one is used. */
  private inline val MaxSearched = 10

  /** Above this many inputs the written order stays. A set of inputs is the bits of an `Int`. */
  private inline val MaxInputs = 30

  /** A new order must be estimated at least this much cheaper than the written one. */
  private inline val Margin = 0.9

  /** A build side costs its rows again: they are hashed, stored, and probed. */
  private inline val BuildWeight = 2.0

  /**
   * `expr` compared with `compare`, over graph columns. `under` is the set of inputs it was
   * written above. `needs` is the set that must be joined before it runs.
   */
  private final case class Test(expr: Expr, compare: ColumnCompare, needs: Int)

  /** The shape found so far. `out` is the visible output, in graph columns. */
  private final case class Flat(
      inputs: Int,
      hung: Vector[Hung],
      equal: Vector[(Int, Int)],
      tests: Vector[Test],
      out: Vector[(Expr, String)],
      written: Shape,
  )

  /** The right side of a left join: input `at`, its keys, and the inputs it was written over. */
  private final case class Hung(at: Int, keys: Vector[(Int, Int)], under: Int)

  private enum Shape:
    case Input(at: Int)
    case Pair(left: Shape, right: Shape)
    case Outer(left: Shape, at: Int)

  /** Whether left joins are taken apart as well, or are inputs of the graph. */
  private final case class Hang(on: Boolean)

  /** True for three or more joined inputs, with any filters and projects between or over them. */
  private def covers(rel: Rel)(using Hang): Boolean =
    inside(rel) && {
      val count = inputsOf(rel)
      count >= 3 && count <= MaxInputs
    }

  def order(
      rel: Rel,
      sources: Vector[Plan[?]],
      lower: Lower,
  ): Option[(PhysicalOp, Vector[Plan[?]])] =
    ordered(rel, sources, lower)(using Hang(true))
      .orElse(ordered(rel, sources, lower)(using Hang(false)))

  private def ordered(
      rel: Rel,
      sources: Vector[Plan[?]],
      lower: Lower,
  )(using hang: Hang): Option[(PhysicalOp, Vector[Plan[?]])] =
    if !covers(rel) || hang.on && !outerBelow(rel) then None
    else
      val (ops, rest) = lowered(rel, sources, lower)
      for
        inputs <- ops
        fields <- all(inputs.map(WideLowering.fieldsOf))
        if fields.forall(_.size < (1 << Shift))
        written <- flatten(rel, 0, fields)
        flat = settled(written)
        if !hang.on || moves(written, flat)
        rows <- all(inputs.map(RowEstimate.of))
        found <- new Search(inputs, fields, rows, flat).best()
      yield (found, rest)

  /** True when a left join is somewhere below an inner join or a filter of the tree. */
  private def outerBelow(rel: Rel)(using Hang): Boolean = rel match
    case Rel.Join(left, right, _, _, _, _, _, _) if joins(rel) => outerIn(left) || outerIn(right)
    case Rel.Join(left, _, _, _, _, _, _, _) if outer(rel) => outerBelow(left)
    case Rel.Filter(input, _, _) if inside(rel) => outerIn(input)
    case Rel.Project(input, _, _) if inside(rel) => outerBelow(input)
    case _ => false

  private def outerIn(rel: Rel)(using Hang): Boolean = rel match
    case Rel.Filter(input, _, _) if inside(rel) => outerIn(input)
    case Rel.Project(input, _, _) if inside(rel) => outerIn(input)
    case _ => outer(rel) || outerBelow(rel)

  /** True when a left join became an inner one, or an inner join can go below one. */
  private def moves(written: Flat, flat: Flat): Boolean =
    val inner = ((1 << flat.inputs) - 1) & ~hungMask(flat)
    flat.hung.size < written.hung.size || flat.hung.exists(one => (inner & ~one.under) != 0)

  private def hungMask(flat: Flat): Int =
    flat.hung.foldLeft(0)((mask, one) => mask | (1 << one.at))

  /**
   * Makes each left join an inner one that an equality or a comparison above it needs to match.
   */
  @tailrec
  private def settled(flat: Flat): Flat =
    flat.hung.find(one => needed(flat, one.at)) match
      case Some(one) =>
        settled(flat.copy(hung = flat.hung.filter(_ != one), equal = flat.equal ++ one.keys))
      case None => flat.copy(written = plain(flat.written, hungMask(flat)))

  private def needed(flat: Flat, at: Int): Boolean =
    flat.equal.exists((a, b) => leafOf(a) == at || leafOf(b) == at) ||
      flat.tests.exists(test => test.compare == Holds && refusesNull(test.expr, at))

  /** True when `expr` compares a column of input `at`, so a null there never passes. */
  private def refusesNull(expr: Expr, at: Int): Boolean = expr match
    case Expr.Call(ColumnExpr.Compare(op, l, r), args) =>
      ordering(op) &&
      Vector(l, r).flatMap(args.lift(_)).flatMap(column(_)).exists(leafOf(_) == at)
    case _ => false

  private def ordering(op: CompareOp): Boolean = op match
    case CompareOp.Eq | CompareOp.Ne | CompareOp.Lt | CompareOp.Le | CompareOp.Gt | CompareOp.Ge =>
      true
    case _ => false

  /** `shape` without the hung inputs, and with an inner join for each that is no longer hung. */
  private def plain(shape: Shape, hung: Int): Shape = shape match
    case Shape.Input(at) => Shape.Input(at)
    case Shape.Pair(left, right) => Shape.Pair(plain(left, hung), plain(right, hung))
    case Shape.Outer(left, at) if (hung & (1 << at)) != 0 => plain(left, hung)
    case Shape.Outer(left, at) => Shape.Pair(plain(left, hung), Shape.Input(at))

  private def all[A](found: Vector[Option[A]]): Option[Vector[A]] =
    if found.forall(_.isDefined) then Some(found.flatten) else None

  /** An unhinted inner join of wide inputs. Anything else is an input of the graph. */
  private def joins(rel: Rel): Boolean = rel match
    case Rel.Join(_, _, _, _, None, false, JoinPlace.Wide, None) => true
    case _ => false

  /** An unhinted left join of wide inputs, when left joins are taken apart. */
  private def outer(rel: Rel)(using hang: Hang): Boolean = rel match
    case Rel.Join(_, _, _, _, None, true, JoinPlace.Wide, None) => hang.on
    case _ => false

  /** True when `rel` is a join, or only filters and closed-form projects over one. */
  private def inside(rel: Rel)(using Hang): Boolean = rel match
    case Rel.Filter(input, _, _) => inside(input)
    case Rel.Project(input, spec, None) => spec.forall((expr, _) => open(expr)) && inside(input)
    case other => joins(other) || outer(other)

  private def open(expr: Expr): Boolean = expr match
    case Expr.Col(_) => true
    case Expr.Call(_, args) => args.forall(open)
    case Expr.Opaque(_, _, _, _) => false

  private def inputsOf(rel: Rel)(using Hang): Int = rel match
    case Rel.Join(left, right, _, _, _, _, _, _) if joins(rel) => inputsOf(left) + inputsOf(right)
    case Rel.Join(left, _, _, _, _, _, _, _) if outer(rel) => inputsOf(left) + 1
    case Rel.Filter(input, _, _) if inside(rel) => inputsOf(input)
    case Rel.Project(input, _, _) if inside(rel) => inputsOf(input)
    case _ => 1

  /** Lowers the inputs in written order, so each scan takes its own source. */
  private def lowered(
      rel: Rel,
      sources: Vector[Plan[?]],
      lower: Lower,
  )(using Hang): (Option[Vector[PhysicalOp]], Vector[Plan[?]]) = rel match
    case Rel.Join(left, right, _, _, _, _, _, _) if joins(rel) =>
      lowered(left, sources, lower) match
        case (Some(first), middle) =>
          val (second, rest) = lowered(right, middle, lower)
          (second.map(first ++ _), rest)
        case (None, rest) => (None, rest)
    case Rel.Join(left, right, _, _, _, _, _, _) if outer(rel) =>
      lowered(left, sources, lower) match
        case (Some(first), middle) =>
          val (second, rest) = lower(right, middle)
          (second.map(first :+ _), rest)
        case (None, rest) => (None, rest)
    case Rel.Filter(input, _, _) if inside(rel) => lowered(input, sources, lower)
    case Rel.Project(input, _, _) if inside(rel) => lowered(input, sources, lower)
    case _ =>
      val (op, rest) = lower(rel, sources)
      (op.map(Vector(_)), rest)

  private def flatten(rel: Rel, first: Int, fields: Vector[Vector[ColumnField]])(using
      Hang,
  ): Option[Flat] =
    rel match
      case Rel.Join(left, right, leftKey, rightKey, _, _, _, _) if joins(rel) =>
        for
          l <- flatten(left, first, fields)
          r <- flatten(right, first + l.inputs, fields)
          keys <- keysOf(l, r, leftKey, rightKey, fields)
        yield Flat(
          l.inputs + r.inputs,
          l.hung ++ r.hung,
          l.equal ++ r.equal ++ keys,
          l.tests ++ r.tests,
          l.out ++ r.out.patch(rightKey.ordinal, Nil, 1),
          Shape.Pair(l.written, r.written),
        )
      case Rel.Join(left, _, leftKey, rightKey, _, _, _, _) if outer(rel) =>
        for
          l <- flatten(left, first, fields)
          at = first + l.inputs
          r <- input(at, fields)
          keys <- keysOf(l, r, leftKey, rightKey, fields)
        yield l.copy(
          inputs = l.inputs + 1,
          hung = l.hung :+ Hung(at, keys, ((1 << l.inputs) - 1) << first),
          out = l.out ++ r.out.patch(rightKey.ordinal, Nil, 1),
          written = Shape.Outer(l.written, at),
        )
      case Rel.Filter(input, at, compare) if inside(rel) =>
        for
          flat <- flatten(input, first, fields)
          (expr, _) <- flat.out.lift(at)
        yield
          val under = ((1 << flat.inputs) - 1) << first
          split(expr, compare).foldLeft(flat)(tested(_, _, under, fields))
      case Rel.Project(input, spec, _) if inside(rel) =>
        for
          flat <- flatten(input, first, fields)
          if spec.forall((expr, _) => Expr.columns(expr).forall(flat.out.isDefinedAt))
        yield flat.copy(out =
          spec.map((expr, name) =>
            (Expr.substitute(expr, at => flat.out.lift(at).fold(Expr.Col(at))(_._1)), name),
          ),
        )
      case _ => input(first, fields)

  private def input(at: Int, fields: Vector[Vector[ColumnField]]): Option[Flat] =
    fields.lift(at).map { found =>
      val out = found.zipWithIndex.map((field, n) => (Expr.Col(global(at, n)), field.name))
      Flat(1, Vector.empty, Vector.empty, Vector.empty, out, Shape.Input(at))
    }

  /** The columns a join compares, or nothing: with only some it would keep more rows. */
  private def keysOf(
      left: Flat,
      right: Flat,
      leftKey: JoinKey,
      rightKey: JoinKey,
      fields: Vector[Vector[ColumnField]],
  ): Option[Vector[(Int, Int)]] =
    all((leftKey.ordinal +: leftKey.more).zip(rightKey.ordinal +: rightKey.more).map { (a, b) =>
      for
        x <- left.out.lift(a).flatMap((expr, _) => column(expr))
        y <- right.out.lift(b).flatMap((expr, _) => column(expr))
        if sameKey(x, y, fields)
      yield (x, y)
    })

  private def column(expr: Expr): Option[Int] = expr match
    case Expr.Col(id) => Some(id)
    case _ => None

  private def sameKey(a: Int, b: Int, fields: Vector[Vector[ColumnField]]): Boolean =
    (fields.lift(leafOf(a)), fields.lift(leafOf(b))) match
      case (Some(left), Some(right)) =>
        WideLowering.keysMatch(left, right, columnOf(a), columnOf(b)) &&
        left.lift(columnOf(a)).exists { field =>
          right.lift(columnOf(b)).exists(other => Schema.sameKind(field.kind, other.kind))
        }
      case _ => false

  private val Holds = ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true))

  /** The parts of an `AND` that must hold, or the filter itself. */
  private def split(expr: Expr, compare: ColumnCompare): Vector[(Expr, ColumnCompare)] =
    expr match
      case Expr.Call(ColumnExpr.And(l, r), args) if compare == Holds =>
        (args.lift(l), args.lift(r)) match
          case (Some(left), Some(right)) => split(left, compare) ++ split(right, compare)
          case _ => Vector((expr, compare))
      case _ => Vector((expr, compare))

  private def tested(
      flat: Flat,
      test: (Expr, ColumnCompare),
      under: Int,
      fields: Vector[Vector[ColumnField]],
  ): Flat =
    val (expr, compare) = test
    equality(expr, compare).filter((a, b) => leafOf(a) != leafOf(b) && sameKey(a, b, fields)) match
      case Some(pair) => flat.copy(equal = flat.equal :+ pair)
      case None =>
        val read = leaves(expr)
        val needs = if read != 0 && total(expr) then read else under
        flat.copy(tests =
          (flat.tests :+ Test(expr, compare, needs)) ++ implied(expr, compare, needs),
        )

  private def equality(expr: Expr, compare: ColumnCompare): Option[(Int, Int)] = expr match
    case Expr.Call(ColumnExpr.Compare(CompareOp.Eq, l, r), args) if compare == Holds =>
      for
        a <- args.lift(l).flatMap(column)
        b <- args.lift(r).flatMap(column)
      yield (a, b)
    case _ => None

  /**
   * What an `OR` over several inputs says about each one alone. When every arm limits an input,
   * the `OR` of those limits holds for it, and it can be filtered before it is joined.
   */
  private def implied(expr: Expr, compare: ColumnCompare, needs: Int): Vector[Test] =
    val arms = if compare == Holds && total(expr) then armsOf(expr) else Vector.empty[Expr]
    if arms.size < 2 || Integer.bitCount(needs) < 2 then Vector.empty
    else
      (0 until MaxInputs).toVector.filter(at => (needs & (1 << at)) != 0).flatMap { at =>
        val limits = arms.map(arm => split(arm, Holds).map(_._1).filter(leaves(_) == (1 << at)))
        if limits.exists(_.isEmpty) then None
        else
          val each = limits.flatMap(folded(ColumnExpr.And(0, 1), _))
          folded(ColumnExpr.Or(0, 1), each).map(Test(_, Holds, 1 << at))
      }

  /** `parts` under a two-sided `op`, left to right. */
  private def folded(op: ColumnExpr, parts: Vector[Expr]): Option[Expr] =
    parts.headOption.map(first =>
      parts.drop(1).foldLeft(first)((left, right) => Expr.Call(op, Vector(left, right))),
    )

  private def armsOf(expr: Expr): Vector[Expr] = expr match
    case Expr.Call(ColumnExpr.Or(l, r), args) =>
      (args.lift(l), args.lift(r)) match
        case (Some(left), Some(right)) => armsOf(left) ++ armsOf(right)
        case _ => Vector(expr)
    case _ => Vector(expr)

  private def leaves(expr: Expr): Int =
    Expr.columns(expr).foldLeft(0)((mask, id) => mask | (1 << leafOf(id)))

  /** True for an expression that gives an answer for every row, so it may run early. */
  private[execution] def total(expr: Expr): Boolean = expr match
    case Expr.Col(_) => true
    case Expr.Call(op, args) =>
      args.forall(total) && (op match
        case _: ColumnExpr.Compare | _: ColumnExpr.And | _: ColumnExpr.Or | _: ColumnExpr.Not |
            _: ColumnExpr.IsNull | _: ColumnExpr.IsTrue | _: ColumnExpr.Lit | _: ColumnExpr.Field |
            _: ColumnExpr.Element | _: ColumnExpr.Lookup | _: ColumnExpr.Size |
            _: ColumnExpr.HasElement | _: ColumnExpr.Slice =>
          true
        case _ => false)
    case Expr.Opaque(_, _, _, _) => false

  /** A joined part: the operator, and the graph column behind each of its output columns. */
  private final case class Built(op: PhysicalOp, columns: Vector[Int])

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Var",
      "org.wartremover.warts.While",
      "org.wartremover.warts.SeqApply",
    ),
  )
  private final class Search(
      inputs: Vector[PhysicalOp],
      fields: Vector[Vector[ColumnField]],
      estimates: Vector[RowEstimate],
      flat: Flat,
  ):
    private val count = inputs.size
    private val inner = ((1 << count) - 1) & ~hungMask(flat)

    /** Columns that must be equal, in sets of two or more. */
    private val classes: Vector[Vector[Int]] =
      flat.equal.foldLeft(Vector.empty[Vector[Int]]) { case (found, (a, b)) =>
        val (hit, other) = found.partition(set => set.contains(a) || set.contains(b))
        other :+ (hit.flatten ++ Vector(a, b)).distinct
      }
    private val classLeaves: Array[Int] =
      classes.map(_.foldLeft(0)((mask, id) => mask | (1 << leafOf(id)))).toArray

    /** The fewest distinct values any member can have: a join on the class divides by it. */
    private val classKeys: Array[Double] =
      classes
        .map(_.foldLeft(Double.MaxValue) { (least, id) =>
          math.min(least, estimates(leafOf(id)).column(columnOf(id)).distinct)
        })
        .toArray

    private val testNeeds: Array[Int] = flat.tests.map(_.needs).toArray
    private val testShare: Array[Double] = flat.tests.map { test =>
      if test.compare == Holds then
        RowEstimate.share(test.expr, id => estimates(leafOf(id)).column(columnOf(id)))
      else 1.0
    }.toArray

    private val base: Array[Double] = estimates.map(_.base).toArray
    private val alone: Array[Double] = Array.tabulate(count) { at =>
      estimates(at).rows * shareWithin(1 << at, 0, 0)
    }
    private val searched = Integer.bitCount(inner) <= MaxSearched && count <= MaxSearched + 4
    private val sets = if searched then inner + 1 else 0
    private val rows = new Array[Double](sets)
    private val costs = Array.fill(sets)(Double.PositiveInfinity)
    private val split = new Array[Int](sets)

    /** The rows of each set the greedy shape joins. */
    private var greedyRows = Map.empty[Int, Double]

    private def rowsOf(mask: Int): Double =
      if searched then rows(mask) else greedyRows.getOrElse(mask, 1.0)

    private def shareWithin(mask: Int, left: Int, right: Int): Double =
      var share = 1.0
      var at = 0
      while at < testNeeds.length do
        val needs = testNeeds(at)
        if (needs & ~mask) == 0 && (left == 0 || ((needs & ~left) != 0 && (needs & ~right) != 0))
        then share *= testShare(at)
        at += 1
      share

    /**
     * What joining input `at` to `rest` divides by. Two keys into one table are one compound key,
     * and a table cannot have more of those than rows. Keys into different tables are taken as
     * independent. Zero means they share no key.
     */
    private def divisor(at: Int, rest: Int): Double =
      val bit = 1 << at
      var keys = 0.0
      var shared = rest
      var found = 0
      var k = 0
      while k < classLeaves.length do
        if (classLeaves(k) & bit) != 0 && (classLeaves(k) & rest) != 0 then
          keys = if found == 0 then classKeys(k) else keys * classKeys(k)
          shared &= classLeaves(k)
          found += 1
        k += 1
      if found > 1 && shared != 0 then
        val other = Integer.numberOfTrailingZeros(shared)
        math.min(keys, math.max(1.0, math.min(base(at), base(other))))
      else keys

    /** The largest estimate over the ways to add the last input, so one guess cannot hide rows. */
    private def estimate(mask: Int): Double =
      if Integer.bitCount(mask) == 1 then math.max(1.0, alone(Integer.numberOfTrailingZeros(mask)))
      else
        var best = 0.0
        var left = mask
        while left != 0 do
          val at = Integer.numberOfTrailingZeros(left)
          val rest = mask & ~(1 << at)
          val by = divisor(at, rest)
          if by > 0.0 && rows(rest) > 0.0 then
            val found = rows(rest) * alone(at) / by * shareWithin(mask, rest, 1 << at)
            best = math.max(best, found)
          left &= left - 1
        // Zero marks a set that is not connected.
        if best > 0.0 then math.max(1.0, best) else 0.0

    /** Cost of joining two costed sides, or infinity when no key links them. */
    private def pairCost(left: Int, right: Int): Double =
      if widestKey(left, right) < 0 then Double.PositiveInfinity
      else
        val matched = rows(left) * rows(right) / between(left, right)
        costs(left) + costs(right) + BuildWeight * math.min(rows(left), rows(right)) +
          math.max(matched, rows(left | right))

    /**
     * The shared class that leaves the fewest matches, which is the key whose values filter the
     * other scan. The join matches the others too, so its cost counts them all.
     */
    private def widestKey(left: Int, right: Int): Int =
      var best = -1
      var k = 0
      while k < classLeaves.length do
        if (classLeaves(k) & left) != 0 && (classLeaves(k) & right) != 0 &&
          (best < 0 || classKeys(k) > classKeys(best))
        then best = k
        k += 1
      best

    private def search(): Unit =
      var mask = 1
      while mask <= inner do
        if (mask & ~inner) == 0 then rows(mask) = estimate(mask)
        if Integer.bitCount(mask) == 1 then costs(mask) = 0.0
        else if rows(mask) > 0.0 then
          var side = (mask - 1) & mask
          while side > 0 do
            val other = mask & ~side
            // Each pair is met twice. The side with the lowest input is the left one.
            if (side & -side) == (mask & -mask) && rows(side) > 0.0 && rows(other) > 0.0 then
              val cost = pairCost(side, other)
              if cost < costs(mask) then
                costs(mask) = cost
                split(mask) = side
            side = (side - 1) & mask
        mask += 1

    private def shapeOf(mask: Int): Shape =
      if Integer.bitCount(mask) == 1 then Shape.Input(Integer.numberOfTrailingZeros(mask))
      else Shape.Pair(shapeOf(split(mask)), shapeOf(mask & ~split(mask)))

    private def maskOf(shape: Shape): Int = shape match
      case Shape.Input(at) => 1 << at
      case Shape.Pair(left, right) => maskOf(left) | maskOf(right)
      case Shape.Outer(left, _) => maskOf(left)

    private def costOf(shape: Shape): Double = shape match
      case Shape.Input(_) => 0.0
      case Shape.Pair(left, right) =>
        val l = maskOf(left)
        val r = maskOf(right)
        // `pairCost` adds the best costs of its sides, so they are replaced by the real ones.
        pairCost(l, r) - costs(l) - costs(r) + costOf(left) + costOf(right)
      case Shape.Outer(left, _) => costOf(left)

    def best(): Option[PhysicalOp] =
      val chosen = if searched then searchedShape() else greedyShape()
      chosen.flatMap(build).flatMap(joinHung).flatMap(finish)

    private def searchedShape(): Option[Shape] =
      search()
      if costs(inner).isInfinite || flat.hung.exists(grows) then None
      else if costs(inner) < Margin * costOf(flat.written) then Some(shapeOf(inner))
      else Some(flat.written)

    /** True when the inner joins would give a left join more rows to look up than it had. */
    private def grows(one: Hung): Boolean =
      val before = rows(one.under & inner)
      before > 0.0 && rows(inner) > before

    /** A joined set of inputs, its estimated rows, and what its joins cost. */
    private final case class Part(shape: Shape, mask: Int, rows: Double, cost: Double)

    private def input(at: Int): Part =
      Part(Shape.Input(at), 1 << at, math.max(1.0, alone(at)), 0.0)

    /** `left` joined to `right`, or nothing when no key links them. */
    private def linked(left: Part, right: Part): Option[Part] =
      if widestKey(left.mask, right.mask) < 0 then None
      else
        val mask = left.mask | right.mask
        val share = shareWithin(mask, left.mask, right.mask)
        val matched = math.max(1.0, left.rows * right.rows / between(left.mask, right.mask))
        val found = math.max(1.0, matched * share)
        val cost = left.cost + right.cost + BuildWeight * math.min(left.rows, right.rows) + matched
        Some(Part(Shape.Pair(left.shape, right.shape), mask, found, cost))

    /** [[divisor]] for two sets: keys that one table on each side holds are one compound key. */
    private def between(left: Int, right: Int): Double =
      var keys = 1.0
      var lefts = left
      var rights = right
      var found = 0
      var k = 0
      while k < classLeaves.length do
        if (classLeaves(k) & left) != 0 && (classLeaves(k) & right) != 0 then
          keys *= classKeys(k)
          lefts &= classLeaves(k)
          rights &= classLeaves(k)
          found += 1
        k += 1
      if found > 1 && lefts != 0 && rights != 0 then
        val most = math.min(
          base(Integer.numberOfTrailingZeros(lefts)),
          base(Integer.numberOfTrailingZeros(rights)),
        )
        math.min(keys, math.max(1.0, most))
      else keys

    private def greedyShape(): Option[Shape] =
      for
        written <- measured(flat.written)
        found <- greedy(Vector.range(0, count).filter(at => (inner & (1 << at)) != 0).map(input))
        chosen = if found.cost < Margin * written.cost then found.shape else written.shape
        _ <- measured(chosen)
      yield chosen

    /** Joins the two parts that give the fewest rows until one is left. */
    @tailrec
    private def greedy(parts: Vector[Part]): Option[Part] =
      if parts.sizeIs <= 1 then parts.headOption
      else
        val pairs = parts.indices.toVector.flatMap { at =>
          parts.take(at).flatMap(left => linked(left, parts(at)))
        }
        pairs.reduceOption((a, b) => if b.rows < a.rows then b else a) match
          case None => None
          case Some(next) => greedy(parts.filter(part => (part.mask & next.mask) == 0) :+ next)

    /** The rows and cost of a shape. It notes the rows of every set in it for [[rowsOf]]. */
    private def measured(shape: Shape): Option[Part] =
      val part = shape match
        case Shape.Input(at) => Some(input(at))
        case Shape.Pair(left, right) =>
          for
            l <- measured(left)
            r <- measured(right)
            both <- linked(l, r)
          yield both
        case Shape.Outer(left, _) => measured(left)
      part.foreach(found => greedyRows = greedyRows.updated(found.mask, found.rows))
      part

    private def build(shape: Shape): Option[Built] = shape match
      case Shape.Input(at) =>
        val columns = fields(at).indices.map(global(at, _)).toVector
        val same = classes.flatMap { set =>
          val own = set.filter(leafOf(_) == at)
          own.headOption.toVector.flatMap(first => own.drop(1).map(equal(first, _)))
        }
        keep(Built(inputs(at), columns), same ++ testsFor(1 << at, 0, 0))
      case Shape.Pair(left, right) =>
        for
          l <- build(left)
          r <- build(right)
          joined <- pair(l, r, maskOf(left), maskOf(right))
        yield joined
      case Shape.Outer(left, _) => build(left)

    /** Joins the right side of each left join to the rows of the inner joins, in written order. */
    private def joinHung(built: Built): Option[Built] =
      flat.hung
        .foldLeft(Option((built, inner))) { case (found, one) =>
          for
            (left, mask) <- found
            places <- all(one.keys.map((a, _) => place(left, a)))
            leftKey <- places.headOption
            rights = one.keys.map((_, b) => columnOf(b))
            rightKey <- rights.headOption
            op = ColumnLower.emitJoin(
              left.op,
              inputs(one.at),
              JoinKey(leftKey, places.drop(1)),
              JoinKey(rightKey, rights.drop(1)),
              None,
              outer = true,
            )
            columns = fields(one.at).indices.map(global(one.at, _)).toVector
            bit = 1 << one.at
            next <- keep(
              Built(op, left.columns ++ columns.patch(rightKey, Nil, 1)),
              testsFor(mask | bit, 0, 0).filterNot(testsFor(mask, 0, 0).contains),
            )
          yield (next, mask | bit)
        }
        .map(_._1)

    private def equal(a: Int, b: Int): (Expr, ColumnCompare) =
      (Expr.Call(ColumnExpr.Compare(CompareOp.Eq, 0, 1), Vector(Expr.Col(a), Expr.Col(b))), Holds)

    private def testsFor(mask: Int, left: Int, right: Int): Vector[(Expr, ColumnCompare)] =
      flat.tests
        .filter(test =>
          (test.needs & ~mask) == 0 &&
            (left == 0 || ((test.needs & ~left) != 0 && (test.needs & ~right) != 0)),
        )
        .map(test => (test.expr, test.compare))

    /**
     * The smaller side is the right one: it is built first, and its keys filter the other scan.
     */
    private def pair(l: Built, r: Built, left: Int, right: Int): Option[Built] =
      val key = widestKey(left, right)
      if key < 0 then None
      else if rowsOf(left) < rowsOf(right) then joined(r, l, right, left, key)
      else joined(l, r, left, right, key)

    private def joined(l: Built, r: Built, left: Int, right: Int, key: Int): Option[Built] =
      for
        a <- classes(key).find(l.columns.contains)
        b <- classes(key).find(r.columns.contains)
        leftKey = l.columns.indexOf(a)
        rightKey = r.columns.indexOf(b)
        op = ColumnLower.emitJoin(l.op, r.op, JoinKey(leftKey), JoinKey(rightKey), None, false)
        others = classes.indices.toVector.filter(_ != key).flatMap { k =>
          for
            x <- classes(k).find(l.columns.contains)
            y <- classes(k).find(r.columns.contains)
          yield equal(x, y)
        }
        found <- keep(
          Built(op, l.columns ++ r.columns.patch(rightKey, Nil, 1)),
          others ++ testsFor(left | right, left, right),
        )
      yield found

    /** Where a graph column is in `built`: itself, or a column it was joined to. */
    private def place(built: Built, id: Int): Option[Int] =
      val direct = built.columns.indexOf(id)
      if direct >= 0 then Some(direct)
      else
        classes
          .find(_.contains(id))
          .flatMap(_.map(built.columns.indexOf(_)).find(_ >= 0))

    /** Filters `built` by every test, in one computed flag when there is more than a column. */
    private def keep(built: Built, tests: Vector[(Expr, ColumnCompare)]): Option[Built] =
      val (flags, stored) = tests.partition((_, compare) => compare == Holds)
      val filtered = stored.foldLeft(Option(built.op)) { case (op, (expr, compare)) =>
        for
          input <- op
          at <- column(expr).flatMap(place(built, _))
        yield PhysicalOp.WideFilter(input, at, compare)
      }
      if flags.isEmpty then filtered.map(op => built.copy(op = op))
      else
        for
          input <- filtered
          known <- WideLowering.fieldsOf(input)
          test <- folded(ColumnExpr.And(0, 1), flags.map(_._1).distinct)
          flag <- Expr.moved(test, place(built, _))
          kept = known.zipWithIndex.map((field, at) => (Expr.Col(at), field.name))
          op <- project(input, known, kept :+ ((flag, unused(known))))
        yield
          val width = known.size
          val tested = PhysicalOp.WideFilter(op, width, Holds)
          // The flag stays as a column no graph column maps to; nothing above reads it.
          Built(tested, built.columns :+ -1)

    private def unused(known: Vector[ColumnField]): String =
      Iterator.from(0).map(n => s"$$j$n").find(name => !known.exists(_.name == name)).getOrElse("")

    private def project(
        op: PhysicalOp,
        known: Vector[ColumnField],
        spec: Vector[(Expr, String)],
    ): Option[PhysicalOp] =
      Executor
        .projectSteps(known, spec)
        .map((steps, out) => PhysicalOp.WideProject(op, steps, out))

    private def finish(built: Built): Option[PhysicalOp] =
      for
        known <- WideLowering.fieldsOf(built.op)
        moved = flat.out.map((expr, name) => Expr.moved(expr, place(built, _)).map(_ -> name))
        spec <- all(moved)
        op <- project(built.op, known, spec)
      yield op

package com.ewoodbury.scarlet.execution

import java.util.concurrent.atomic.AtomicInteger

import com.ewoodbury.scarlet.columnar.internal.HeldBytes
import com.ewoodbury.scarlet.core.internal.Partition

/**
 * Groups that a plan has more than once, over the same rows. A full join is such a plan: it is a
 * left join and the right rows that match nothing, and both read both sides. Each such group runs
 * once, before the rest, and its rows are kept for every place that reads them.
 *
 * Only groups and distinct rows are shared, because those are usually far fewer than what they
 * read. Rows that take much of the free memory are not kept, and then each place makes its own,
 * which it can write to files.
 */
private[execution] object RepeatedParts:
  import Executor.{Piece, Tree}
  import WideColumnExchange.ColumnSlice

  /** Kept rows may take one of this many parts of the memory that is free. */
  private val FreeShare = 8L

  private val keptParts = new AtomicInteger(0)
  private val droppedParts = new AtomicInteger(0)

  /** Groups that were shared since the last reset, and those whose rows did not fit. */
  private[execution] def runsForTest: (Int, Int) = (keptParts.get(), droppedParts.get())

  private[execution] def resetRunsForTest(): Unit =
    keptParts.set(0)
    droppedParts.set(0)

  private type Rows = Seq[Partition[ColumnSlice]]

  /** A tree that holds the group `part` and then runs `after`. */
  private final case class Place(tree: Tree, part: Tree, after: Vector[Piece])

  /** Runs `body` with `tree`, whose repeated groups are read from memory where they fit. */
  def once[A](tree: Tree, query: QueryContext)(body: Tree => A): A =
    // All places are found before any group runs: that leaves its marks on the scans it reads.
    val found = repeated(tree)
    if found.isEmpty then body(tree)
    else
      query.memory.holder { own =>
        val kept = found.flatMap { places =>
          places.headOption.toVector.flatMap { first =>
            val rows = Executor.eval(first.part, query)
            // A group of no rows may give no batch, and then there are no fields to read later.
            val fits = ColumnSlices.fieldsOption(rows).isDefined &&
              HeldBytes.of(ExecutorBounded.batchesOf(rows)) <= query.memory.free / FreeShare
            val _ = (if fits then keptParts else droppedParts).incrementAndGet()
            if fits then
              ExecutorBounded.batchesOf(rows).foreach(own.add)
              places.map(place => (place, rows))
            else
              scansOf(first.part).foreach(_.readAgain())
              Vector.empty[(Place, Rows)]
          }
        }
        body(replaced(tree, kept))
      }

  /** The places of each group that `tree` has more than once. A group inside one is left out. */
  private def repeated(tree: Tree): Vector[Vector[Place]] =
    placesOf(tree) match
      case all if all.sizeIs < 2 => Vector.empty[Vector[Place]]
      case all =>
        val alike = all.foldLeft(Vector.empty[Vector[Place]]) { (groups, place) =>
          val at = groups.indexWhere(_.headOption.exists(first => same(first.part, place.part)))
          if at < 0 then groups :+ Vector(place)
          else groups.zipWithIndex.map((group, i) => if i == at then group :+ place else group)
        }
        val twice = alike.filter(_.sizeIs > 1)
        val inside = twice.flatten.flatMap(place => childrenOf(place.part).flatMap(placesOf))
        twice
          .map(_.filterNot(place => inside.exists(_.tree eq place.tree)))
          .filter(_.sizeIs > 1)

  /** Every group in `tree`. */
  private def placesOf(tree: Tree): Vector[Place] =
    placeOf(tree).toVector ++ childrenOf(tree).flatMap(placesOf)

  /** A chain up to its last group, or distinct rows. */
  private def placeOf(tree: Tree): Option[Place] = tree match
    case Tree.Chain(input, pieces) =>
      val end = pieces.lastIndexWhere {
        case Piece.Group(_, _, _, _, _) | Piece.GroupList(_, _) => true
        case _ => false
      } + 1
      Option.when(end > 0)(
        Place(tree, Tree.Chain(input, pieces.take(end)), pieces.drop(end)),
      )
    case Tree.Distinct(_) => Some(Place(tree, tree, Vector.empty[Piece]))
    case _ => None

  private def childrenOf(tree: Tree): Vector[Tree] = tree match
    case Tree.Scan(_) => Vector.empty[Tree]
    case Tree.Chain(input, _) => Vector(input)
    case Tree.Join(left, right, _, _, _, _, _, _) => Vector(left, right)
    case Tree.Union(left, right) => Vector(left, right)
    case Tree.Distinct(input) => Vector(input)
    case Tree.Intersect(left, right, _) => Vector(left, right)
    case Tree.Except(left, right, _) => Vector(left, right)
    case Tree.Window(input, _, _, _, _) => Vector(input)

  private def replaced(tree: Tree, kept: Vector[(Place, Rows)]): Tree =
    kept.find((place, _) => place.tree eq tree) match
      case Some((place, rows)) =>
        val scan = Tree.Scan(PhysicalOp.Scan(PhysicalOp.Kind.Columns, rows))
        if place.after.isEmpty then scan else Tree.Chain(scan, place.after)
      case None =>
        tree match
          case Tree.Scan(_) => tree
          case Tree.Chain(input, pieces) => Tree.Chain(replaced(input, kept), pieces)
          case join: Tree.Join =>
            join.copy(left = replaced(join.left, kept), right = replaced(join.right, kept))
          case Tree.Union(left, right) => Tree.Union(replaced(left, kept), replaced(right, kept))
          case Tree.Distinct(input) => Tree.Distinct(replaced(input, kept))
          case Tree.Intersect(left, right, all) =>
            Tree.Intersect(replaced(left, kept), replaced(right, kept), all)
          case Tree.Except(left, right, all) =>
            Tree.Except(replaced(left, kept), replaced(right, kept), all)
          case window: Tree.Window => window.copy(input = replaced(window.input, kept))

  private def scansOf(tree: Tree): Vector[TableScanStream.ScanPartitions] = tree match
    case Tree.Scan(scan) =>
      scan.partitions match
        case stream: TableScanStream.ScanPartitions => Vector(stream)
        case _ => Vector.empty[TableScanStream.ScanPartitions]
    case other => childrenOf(other).flatMap(scansOf)

  /** Whether both give the same rows. Every scan in a plan is an object of its own. */
  private def same(one: Tree, other: Tree): Boolean = (one, other) match
    case (Tree.Scan(a), Tree.Scan(b)) =>
      (a.partitions, b.partitions) match
        case (a: TableScanStream.ScanPartitions, b: TableScanStream.ScanPartitions) =>
          a.sameRows(b)
        case (a, b) => a eq b
    case (Tree.Chain(a, pieces), Tree.Chain(b, others)) => pieces == others && same(a, b)
    case (Tree.Distinct(a), Tree.Distinct(b)) => same(a, b)
    case (a: Tree.Join, b: Tree.Join) =>
      a.copy(left = b.left, right = b.right) == b && same(a.left, b.left) &&
      same(a.right, b.right)
    case (Tree.Union(a, b), Tree.Union(c, d)) => same(a, c) && same(b, d)
    case (Tree.Intersect(a, b, all), Tree.Intersect(c, d, every)) =>
      all == every && same(a, c) && same(b, d)
    case (Tree.Except(a, b, all), Tree.Except(c, d, every)) =>
      all == every && same(a, c) && same(b, d)
    case (a: Tree.Window, b: Tree.Window) => a.copy(input = b.input) == b && same(a.input, b.input)
    case _ => false

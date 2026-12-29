package com.ewoodbury.scarlet.execution

import scala.annotation.tailrec

import com.ewoodbury.scarlet.columnar.internal.GroupTop
import com.ewoodbury.scarlet.core.internal.Measure
import com.ewoodbury.scarlet.execution.Executor.{Piece, Step}

/**
 * Takes the first rows of a sort before the columns that the sort does not read are computed. An
 * average of a million groups is then computed for the ten that are shown.
 */
private[execution] object TopFirst:

  /**
   * The pieces with a top-N ahead of the computes next to it, when `pieces` starts with such a
   * pair over rows of `width` columns. None when a sort key is itself computed there.
   */
  def move(pieces: Vector[Piece], width: Int): Option[Vector[Piece]] = pieces match
    case Piece.Narrow(steps) +: Piece.Top(keys, count) +: after =>
      // A filter decides which rows there are, so it and the steps before it stay in front.
      val stay = steps.lastIndexWhere(drops) + 1
      val (first, last) = steps.splitAt(stay)
      val before = widthAfter(first, width)
      val sources = keys.map(key => source(last.toArray, key.ordinal, before))
      Option.when(last.exists(computes) && sources.forall(_.isDefined)) {
        val moved = keys.zip(sources.flatten).map((key, at) => key.copy(ordinal = at))
        (if first.isEmpty then Vector.empty else Vector(Piece.Narrow(first))) ++
          (Piece.Top(moved, count) +: Piece.Narrow(last) +: after)
      }
    case _ => None

  /**
   * The top-N that reads the groups of `keys` and `measures`, when `after` starts with one and
   * nothing before it drops a group. The groups are the keys, their row count and the measures.
   */
  def of(after: Vector[Piece], keys: Vector[Int], measures: Vector[Measure]): Option[GroupTop] =
    val width = keys.size + 1 + measures.size
    after match
      case Piece.Top(wanted, count) +: _ => Some(GroupTop(wanted, count))
      case Piece.Narrow(steps) +: Piece.Top(wanted, count) +: _ if !steps.exists(drops) =>
        val sources = wanted.map(key => source(steps.toArray, key.ordinal, width))
        Option.when(sources.forall(_.isDefined)) {
          val moved = wanted.zip(sources.flatten).map((key, at) => key.copy(ordinal = at))
          GroupTop(moved, count)
        }
      case _ => None

  private def drops(step: Step): Boolean = step match
    case Step.Filter(_, _) => true
    case Step.Project(_) | Step.Compute(_, _) => false

  private def computes(step: Step): Boolean = step match
    case Step.Compute(_, _) => true
    case Step.Project(_) | Step.Filter(_, _) => false

  private def widthAfter(steps: Vector[Step], width: Int): Int =
    steps.foldLeft(width) {
      case (_, Step.Project(spec)) => spec.size
      case (now, Step.Compute(_, _)) => now + 1
      case (now, Step.Filter(_, _)) => now
    }

  /** The column of the rows before `steps` that column `ordinal` after them copies. */
  private def source(steps: Array[Step], ordinal: Int, width: Int): Option[Int] =
    val widths =
      steps.toVector.scanLeft(width)((now, step) => widthAfter(Vector(step), now)).toArray
    back(steps, widths, steps.length - 1, ordinal)

  @tailrec
  private def back(steps: Array[Step], widths: Array[Int], at: Int, ordinal: Int): Option[Int] =
    if at < 0 then Some(ordinal)
    else
      steps(at) match
        case Step.Project(spec) =>
          spec.lift(ordinal) match
            case Some((from, _)) => back(steps, widths, at - 1, from)
            case None => None
        case Step.Compute(_, _) =>
          if ordinal >= widths(at) then None else back(steps, widths, at - 1, ordinal)
        case Step.Filter(_, _) => back(steps, widths, at - 1, ordinal)

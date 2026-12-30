package com.ewoodbury.scarlet.execution

import scala.annotation.tailrec

import com.ewoodbury.scarlet.core.internal.SortKey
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
      val from = sources(last, keys, widthAfter(first, width))
      Option.when(last.exists(computes) && from.forall(_.isDefined)) {
        val moved = keys.zip(from.flatten).map((key, at) => key.copy(ordinal = at))
        (if first.isEmpty then Vector.empty else Vector(Piece.Narrow(first))) ++
          (Piece.Top(moved, count) +: Piece.Narrow(last) +: after)
      }
    case _ => None

  /** The column of rows of `width` columns that each key after `steps` copies. */
  def sources(steps: Vector[Step], keys: Vector[SortKey], width: Int): Vector[Option[Int]] =
    val before = steps.toArray
    keys.map(key => source(before, key.ordinal, width))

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

package com.ewoodbury.scarlet.core.internal

/**
 * One window frame for `sum`, `count`, and `avg`.
 *
 * The default with no ORDER BY is the whole partition. The default with an ORDER BY is RANGE
 * unbounded preceding to the current row, peers included. A RANGE frame of a literal offset is a
 * value distance on a single numeric ORDER BY key, peers included.
 */
private[scarlet] enum WindowUnits:
  case Rows
  case Range

private[scarlet] enum WindowBound:
  case UnboundedPreceding
  case Preceding(count: Int)
  case CurrentRow
  case Following(count: Int)
  case UnboundedFollowing

private[scarlet] final case class WindowFrame(
    units: WindowUnits,
    start: WindowBound,
    end: WindowBound,
)

private[scarlet] object WindowFrame:

  val wholePartition: WindowFrame =
    WindowFrame(WindowUnits.Range, WindowBound.UnboundedPreceding, WindowBound.UnboundedFollowing)

  val rangeToCurrent: WindowFrame =
    WindowFrame(WindowUnits.Range, WindowBound.UnboundedPreceding, WindowBound.CurrentRow)

  def default(keys: Vector[SortKey]): WindowFrame =
    if keys.isEmpty then wholePartition else rangeToCurrent

  def isWholePartition(frame: WindowFrame): Boolean =
    (frame.start, frame.end) match
      case (WindowBound.UnboundedPreceding, WindowBound.UnboundedFollowing) => true
      case _ => false

  def isRangeToCurrent(frame: WindowFrame): Boolean =
    (frame.units, frame.start, frame.end) match
      case (WindowUnits.Range, WindowBound.UnboundedPreceding, WindowBound.CurrentRow) => true
      case _ => false

  def hasLiteralOffset(frame: WindowFrame): Boolean =
    offset(frame.start) || offset(frame.end)

  private def offset(bound: WindowBound): Boolean = bound match
    case WindowBound.Preceding(_) | WindowBound.Following(_) => true
    case _ => false

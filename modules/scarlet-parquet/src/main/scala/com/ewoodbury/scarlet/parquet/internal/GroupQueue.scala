package com.ewoodbury.scarlet.parquet.internal

/**
 * What the workers of one scan do next: read a row group nobody has, or else help with one that is
 * being read.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[parquet] final class GroupQueue(groups: Int):
  import GroupQueue.*

  private var next = 0
  // Groups that a worker has taken and may still cut into pieces.
  private var opening = 0
  private var open = Vector.empty[SplitGroup]
  private var stopped = false

  def take(): Work = synchronized {
    var found = Option.empty[Work]
    while found.isEmpty do
      if stopped then found = Some(Work.Done)
      else if next < groups then
        opening += 1
        next += 1
        found = Some(Work.Open(next - 1))
      else
        open = open.filter(_.share > 0.0)
        open.maxByOption(_.share) match
          case Some(split) =>
            split.join()
            found = Some(Work.Help(split))
          case None if opening == 0 => found = Some(Work.Done)
          case None => wait()
    found.getOrElse(Work.Done)
  }

  /** Must follow each [[Work.Open]], with the group when others can help to read it. */
  def opened(split: Option[SplitGroup]): Unit = synchronized {
    opening -= 1
    split.foreach { group =>
      group.join()
      open :+= group
    }
    notifyAll()
  }

  /** Ends the scan. */
  def stop(): Unit = synchronized {
    stopped = true
    notifyAll()
  }

private[parquet] object GroupQueue:
  enum Work:
    case Open(group: Int)
    case Help(split: SplitGroup)
    case Done

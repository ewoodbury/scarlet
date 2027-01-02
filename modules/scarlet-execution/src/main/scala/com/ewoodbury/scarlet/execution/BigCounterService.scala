package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.{ExecutionService, Plan, RowCounter}

/**
 * Runs [[DefaultExecutionService]] after asking parquet whether a plan is already answered.
 *
 * The footer object stays untouched: other open pulls edit it. A missing parquet module leaves
 * every call on the service that was already registered.
 */
private[scarlet] class BigCounterService extends DefaultExecutionService:

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  override def execute[A](plan: Plan[A]): Seq[A] =
    CounterBridge.replaced(plan) match
      case Some(fast) => super.execute(fast.asInstanceOf[Plan[A]])
      case None => super.execute(plan)

  override def count[A](plan: Plan[A]): Long =
    CounterBridge.counted(plan).getOrElse(super.count(plan))

  override def countWideDistinct(plan: Plan[Row], ordinal: Int): Long =
    CounterBridge.distinct(plan, ordinal).getOrElse(super.countWideDistinct(plan, ordinal))

private[scarlet] object BigCounterService:

  /** Wraps the registered service once. A service that is not the default is left in place. */
  def install(): Unit =
    ExecutionService.get match
      case _: BigCounterService => ()
      case _: DefaultExecutionService =>
        ExecutionService.set(new BigCounterService)
      case _ => ()

private object CounterBridge:

  private val loaded: Option[RowCounter] = load()

  def replaced(plan: Plan[?]): Option[Plan[?]] =
    loaded.flatMap(_.replaced(plan))

  def counted(plan: Plan[?]): Option[Long] =
    loaded.flatMap(_.counted(plan))

  def distinct(plan: Plan[Row], ordinal: Int): Option[Long] =
    loaded.flatMap(_.distinct(plan, ordinal))

  /**
   * Scala 3 keeps `MODULE$` on the module class, not on the static-forwarder class. The name
   * without `$` has the methods and no field, so a lookup there always misses.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def load(): Option[RowCounter] =
    try
      val cls = Class.forName("com.ewoodbury.scarlet.parquet.internal.BigCounters$")
      cls.getField("MODULE$").get(null) match
        case found: RowCounter => Some(found)
        case _ => None
    catch
      case _: ClassNotFoundException | _: NoSuchFieldException | _: IllegalAccessException =>
        None

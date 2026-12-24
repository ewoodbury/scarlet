package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.internal.Plan
import com.ewoodbury.scarlet.runtime.ScarletLogger

/**
 * One `ScarletLogger` WARNING line for a lowering that returns `None`. The line goes through the
 * JDK `System.Logger`, so a host routes it with its own bridge; the default JUL console handler
 * shows WARNING, so the line still appears when the flag is on.
 *
 * [[PhysicalPlanner.lower]] calls [[traced]] only when the active query's `traceLowering` flag is
 * set. Every other call returns before a string is built. A successful `lower` does not reach
 * [[note]]. A speculative `None` that a later arm recovers is dropped: [[traced]] logs only when
 * the whole plan stays empty, and it logs one line.
 *
 * [[captured]] records the same line for [[QueryExplain]] without logging and without the flag:
 * inside its body the notes record as if the flag were on, and the line comes back as the result.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[execution] object LoweringTrace:

  private val logger = ScarletLogger.named("com.ewoodbury.scarlet.execution.LoweringTrace")

  private final class Slot:
    var line: String = ""

  private val slots: ThreadLocal[Slot] = ThreadLocal.withInitial(() => new Slot)

  private val capturing: ThreadLocal[Boolean] = ThreadLocal.withInitial(() => false)

  /** Run `run` and log the refusal line when it returns `None`. The flag is already on. */
  def traced(plan: Plan[?])(run: Plan[?] => Option[PhysicalOp]): Option[PhysicalOp] =
    val slot = slots.get()
    slot.line = ""
    try
      val result = run(plan)
      if (result.isEmpty) then logger.warn(shown(slot.line, plan))
      result
    finally slot.line = ""

  /**
   * Run `run` and return its result with the refusal line it recorded, without printing. Notes
   * record inside the body as if `traceLowering` were on; the line is empty when the lowering
   * succeeded, and [[shown]]'s fallback line when the refusal recorded nothing.
   */
  def captured(plan: Plan[?])(run: Plan[?] => Option[PhysicalOp]): (Option[PhysicalOp], String) =
    val slot = slots.get()
    val previous = capturing.get()
    capturing.set(true)
    slot.line = ""
    try
      val result = run(plan)
      (result, if (result.isEmpty) shown(slot.line, plan) else "")
    finally
      slot.line = ""
      capturing.set(previous)

  /** Direct refusal addressed by the plan-node name. The name is a constant. */
  def note(node: String, kind: PhysicalOp.Kind, lowering: String): Unit =
    if (tracing) then record(node, kind.productPrefix, lowering)

  /** Two children lowered and their kinds do not make a kernel. */
  def note(
      node: Plan[?],
      left: PhysicalOp.Kind,
      right: PhysicalOp.Kind,
      lowering: String,
  ): Unit =
    if (tracing) then record(nodeName(node), pairKind(left, right), lowering)

  /** Two children lowered and their kinds do not make a kernel. The node name is a constant. */
  def note(
      node: String,
      left: PhysicalOp.Kind,
      right: PhysicalOp.Kind,
      lowering: String,
  ): Unit =
    if (tracing) then record(node, pairKind(left, right), lowering)

  /** Refusal with no physical kind in scope. */
  def note(node: Plan[?], lowering: String): Unit =
    if (tracing) then record(nodeName(node), "none", lowering)

  /** Propagation. Keeps a child's note. Records `lowering` only when nothing else has. */
  def noteIfEmpty(node: Plan[?], lowering: String): Unit =
    if (tracing && slots.get().line.isEmpty) then record(nodeName(node), "none", lowering)

  /** Propagation. The node name is a constant. */
  def noteIfEmpty(node: String, lowering: String): Unit =
    if (tracing && slots.get().line.isEmpty) then record(node, "none", lowering)

  /** True when the trace flag is on, or when [[captured]] is recording on this thread. */
  private def tracing: Boolean =
    PhysicalPlanner.activeConf.traceLowering || capturing.get()

  private def shown(noted: String, plan: Plan[?]): String =
    if (noted.nonEmpty) then noted else fallback(plan)

  private def fallback(plan: Plan[?]): String =
    s"lowering refused node=${nodeName(plan)} kind=none lowering=PhysicalPlanner"

  private def record(node: String, kind: String, lowering: String): Unit =
    slots.get().line = s"lowering refused node=$node kind=$kind lowering=$lowering"

  private def pairKind(left: PhysicalOp.Kind, right: PhysicalOp.Kind): String =
    s"${left.productPrefix}/${right.productPrefix}"

  private def nodeName(plan: Plan[?]): String = plan match
    case product: Product => product.productPrefix

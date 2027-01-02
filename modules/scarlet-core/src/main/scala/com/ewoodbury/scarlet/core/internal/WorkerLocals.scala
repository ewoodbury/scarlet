package com.ewoodbury.scarlet.core.internal

import com.ewoodbury.scarlet.core.QueryOptions

/** Opaque bag for a snapshot of caller-scoped worker state. */
private[scarlet] final class WorkerSnapshot private[core] (
    private[core] val raw: Any,
    private[core] val job: Option[Long],
    private[core] val options: QueryOptions,
    private[core] val conf: Option[EngineConfig],
    private[core] val memory: Option[MemoryScope],
    private[core] val lead: Option[TextLeadGate.Spec],
)

/**
 * Lets a scheduler copy caller-scoped state onto a pool worker. The runtime module registers a
 * hook that captures the thread-local `com.ewoodbury.scarlet.runtime.ScarletRuntime` override;
 * schedulers snapshot on the submitting thread and restore around the worker body. The snapshot
 * also carries [[JobScope]] so shuffle, broadcast, and spill writes on a worker stay tagged with
 * the submitting job, the [[QueryOptions]] bound on the submitting thread so the worker's
 * checkpoints, spill stores, and nested actions see the same per-query options, the query's
 * [[MemoryScope]] so what a worker allocates is counted for the query, the thread-scoped
 * [[com.ewoodbury.scarlet.core.internal.EngineConfig]] engine override so a ScarletEngine's conf
 * reaches its workers, and a [[TextLeadGate]] spec so a top-n can drop values while decoding.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Any",
    "org.wartremover.warts.AsInstanceOf",
    "org.wartremover.warts.Null",
    "org.wartremover.warts.Var",
  ),
)
private[scarlet] object WorkerLocals:
  @volatile private var take: () => Any = () => ()

  @volatile private var use: (Any, () => Any) => Any = (_, body) => body()

  def register(snapshot: () => Any, using: (Any, () => Any) => Any): Unit =
    take = snapshot
    use = using

  def snapshot(): WorkerSnapshot =
    new WorkerSnapshot(
      take(),
      JobScope.current,
      QueryOptions.current,
      Option(EngineConfig.currentOverride),
      MemoryScope.current,
      Option(TextLeadGate.current),
    )

  def using[A](captured: WorkerSnapshot)(body: => A): A =
    def restore(): A =
      val run: () => A = () =>
        JobScope.restore(captured.job) {
          QueryOptions.using(captured.options) {
            MemoryScope.using(captured.memory) {
              use(captured.raw, () => body).asInstanceOf[A]
            }
          }
        }
      captured.lead match
        case Some(spec) => TextLeadGate.using(spec)(run())
        case None => TextLeadGate.using(null)(run())
    captured.conf match
      case Some(conf) => EngineConfig.withOverride(conf)(restore())
      case None => EngineConfig.withoutOverride(restore())

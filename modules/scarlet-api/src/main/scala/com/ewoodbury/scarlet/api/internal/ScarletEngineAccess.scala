package com.ewoodbury.scarlet.api.internal

import java.lang.invoke.{MethodHandle, MethodHandles, MethodType}
import java.util.concurrent.ExecutorService
import java.util.concurrent.atomic.AtomicReference

import com.ewoodbury.scarlet.api.{DatasetService, ScarletEngine}
import com.ewoodbury.scarlet.core.internal.EngineConfig

/** Internal engine construction and runtime registration for the scarlet modules. */
private[scarlet] object ScarletEngineAccess:

  /**
   * The runtime an engine owns: built by the execution module's factory, closed with the engine.
   */
  trait EngineRuntime extends AutoCloseable:
    /** Runs `body` with this runtime as the calling thread's Scarlet runtime. */
    def scoped[A](body: => A): A

  /** Builds an engine runtime from a conf; `executor` is a host pool the engine borrows. */
  type RuntimeFactory = (EngineConfig, Option[ExecutorService]) => EngineRuntime

  private val ctor: MethodHandle =
    MethodHandles
      .privateLookupIn(classOf[ScarletEngine], MethodHandles.lookup())
      .findConstructor(
        classOf[ScarletEngine],
        MethodType.methodType(
          java.lang.Void.TYPE,
          classOf[EngineConfig],
          classOf[EngineRuntime],
        ),
      )

  private val confGetter: MethodHandle =
    MethodHandles
      .privateLookupIn(classOf[ScarletEngine], MethodHandles.lookup())
      .findGetter(classOf[ScarletEngine], "conf", classOf[EngineConfig])

  // Installed once by the execution module's initialization; absent when that module is not on
  // the classpath, which engine creation reports.
  private val runtimeFactory = new AtomicReference[Option[RuntimeFactory]](None)

  def conf(engine: ScarletEngine): EngineConfig =
    confGetter.invoke(engine) match
      case found: EngineConfig => found
      case _ => throw new IllegalStateException("ScarletEngine is missing its configuration")

  private def build(conf: EngineConfig, runtime: EngineRuntime): ScarletEngine =
    ctor.invoke(conf, runtime) match
      case found: ScarletEngine => found
      case _ => throw new IllegalStateException("ScarletEngine constructor returned another type")

  /** Creates an engine over `conf`; it owns its row scheduler and morsel pool. */
  def apply(conf: EngineConfig): ScarletEngine =
    create(conf, None)

  /**
   * Creates an engine over `conf` that borrows `executor`: the engine runs its row tasks on the
   * pool and leaves it running when the engine closes.
   */
  def apply(conf: EngineConfig, executor: ExecutorService): ScarletEngine =
    create(conf, Some(executor))

  private def create(conf: EngineConfig, executor: Option[ExecutorService]): ScarletEngine =
    DatasetService.ensureModuleLoaded()
    runtimeFactory.get() match
      case Some(factory) => build(conf, factory(conf, executor))
      case None =>
        throw new IllegalStateException(
          "cannot create a ScarletEngine: the execution module is not on the classpath " +
            "(scarlet-execution installs the engine runtime)",
        )

  /** Installs the engine runtime factory; the execution module calls it once at initialization. */
  def registerEngineRuntime(factory: RuntimeFactory): Unit =
    runtimeFactory.set(Some(factory))

package com.ewoodbury.scarlet.execution

import java.util.concurrent.ExecutorService

import com.ewoodbury.scarlet.api.internal.ScarletEngineAccess
import com.ewoodbury.scarlet.core.MorselExecutors
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.runtime.local.{
  HashPartitioner,
  LocalBroadcastService,
  LocalShuffleService,
  LocalTaskScheduler,
}

/**
 * Builds the runtime a [[ScarletEngine]] owns: a row scheduler over an owned pool or a borrowed
 * host pool, the local shuffle, partitioner, and broadcast services, and an owned morsel pool
 * sized from the engine's conf. [[ExecutionModuleInit.initialize]] installs it as the engine
 * runtime factory.
 */
private[execution] object ScarletEngineRuntime:

  def create(
      conf: EngineConfig,
      executor: Option[ExecutorService],
  ): ScarletEngineAccess.EngineRuntime =
    val scheduler = executor match
      case Some(pool) => LocalTaskScheduler.wrap(pool)
      case None =>
        new LocalTaskScheduler(conf.threadPoolSize, namePrefix = "scarlet-engine-task-")
    val components = ScarletRuntime.RuntimeComponents(
      scheduler = scheduler,
      shuffle = new LocalShuffleService,
      partitioner = new HashPartitioner,
      broadcast = new LocalBroadcastService,
      morsels = MorselExecutors.create(conf.threadPoolSize),
    )
    new ScarletEngineAccess.EngineRuntime:
      def scoped[A](body: => A): A =
        ScarletRuntime.withForCurrentThread(components)(body)

      def close(): Unit = components.close()

end ScarletEngineRuntime

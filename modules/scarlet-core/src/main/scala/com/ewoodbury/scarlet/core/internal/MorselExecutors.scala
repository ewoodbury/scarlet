package com.ewoodbury.scarlet.core.internal
import com.ewoodbury.scarlet.core.internal.Check.require
import com.ewoodbury.scarlet.core.internal.EngineConfig

/**
 * Process-wide compatibility morsel executor and a factory for owned instances. The columnar
 * module registers the real factory; until then [[compatibility]] runs work on the caller so
 * runtime initialization does not depend on columnar being loaded.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Var",
    "org.wartremover.warts.Null",
    "org.wartremover.warts.Equals",
  ),
)
private[scarlet] object MorselExecutors:
  @volatile private var factory: Int => MorselExecutor = _ => Inline

  @volatile private var installed: MorselExecutor | Null = null

  def register(create: Int => MorselExecutor): Unit =
    factory = create
    installed = null

  def create(size: Int): MorselExecutor = factory(size)

  def compatibility: MorselExecutor = Compatibility

  private object Compatibility extends MorselExecutor:
    def map[M, A](morsels: Vector[M], parallelism: Int)(worker: (Int, M) => A): Vector[A] =
      current.map(morsels, parallelism)(worker)

    override def mapSteps[M, A](steps: Vector[M], parallelism: Int)(
        worker: (Int, M) => A,
    ): Vector[A] = current.mapSteps(steps, parallelism)(worker)

    def mapByThread[M, A](morsels: Vector[M], parallelism: Int)(worker: (Int, M) => A): Vector[A] =
      current.mapByThread(morsels, parallelism)(worker)

    /** The process default stays up for compatibility callers; close a distinct owned instance. */
    def shutdown(): Unit = ()

    private def current: MorselExecutor =
      val existing = installed
      if existing != null then existing
      else
        this.synchronized {
          val again = installed
          if again != null then again
          else
            val created = factory(EngineConfig.get.threadPoolSize)
            if created eq Inline then created
            else
              installed = created
              created
        }

  /** Used only before the columnar factory is registered. Does not own a pool. */
  private object Inline extends MorselExecutor:
    def map[M, A](morsels: Vector[M], parallelism: Int)(worker: (Int, M) => A): Vector[A] =
      requireParallelism(parallelism)
      morsels.iterator.zipWithIndex.map { (morsel, index) =>
        worker(index, morsel)
      }.toVector

    def mapByThread[M, A](morsels: Vector[M], parallelism: Int)(worker: (Int, M) => A): Vector[A] =
      requireParallelism(parallelism)
      morsels.iterator.map(morsel => worker(0, morsel)).toVector

    def shutdown(): Unit = ()

    private def requireParallelism(parallelism: Int): Unit =
      require(parallelism > 0, s"parallelism must be positive, got $parallelism")

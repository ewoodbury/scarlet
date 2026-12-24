package com.ewoodbury.scarlet.columnar.internal

import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicLong, AtomicReference}

import com.ewoodbury.scarlet.core.internal.EngineConfig

/**
 * Shared shuffle-hash build-bucket spill shell. The caller supplies the byte estimate, the split,
 * the join kernel, and a per-morsel prepare, so the inner loops do not box keys. An int or long
 * estimate reads the row count. A string estimate also reads that bucket's dictionary, and its
 * prepare compacts each morsel so the read-back piece is not charged for the parent dictionary.
 */
private[scarlet] final class HashJoinSpillCore(
    val probeFailed: String,
    estimate: ColumnBatch => Long,
    emptyJoin: ColumnBatch,
    partitionWithin: (ColumnBatch, Int, Int, Int) => Vector[ColumnBatch],
    joinKernel: (ColumnBatch, ColumnBatch) => ColumnBatch,
    prepareMorsel: ColumnBatch => ColumnBatch,
    pieceLabel: String,
):

  private val filesWritten = new AtomicLong
  private val probeFault = new AtomicBoolean(false)
  private val lastDirectory = new AtomicReference("")
  private val overBudgetBuckets = new AtomicInteger
  private val openTables = new AtomicInteger
  private val maxOpenTables = new AtomicInteger

  def exceeds(bucket: ColumnBatch, conf: EngineConfig): Boolean =
    if (!conf.spillEnabled) then false
    else if (bucket.length == 0) then false
    else estimate(bucket) > conf.spillBudgetBytes

  def finish(
      buildBuckets: Vector[ColumnBatch],
      probeBuckets: Vector[ColumnBatch],
      parallelism: Int,
      conf: EngineConfig,
  ): Vector[ColumnBatch] =
    require(
      buildBuckets.length == probeBuckets.length,
      s"partition counts ${buildBuckets.length} and ${probeBuckets.length} differ",
    )
    require(parallelism > 0, s"parallelism must be positive, got $parallelism")
    // The armed-failure hook counts over-budget buckets within this call, not across the JVM.
    overBudgetBuckets.set(0)
    val parentWidth = buildBuckets.length
    Vector.tabulate(parentWidth) { index =>
      val buildBucket = at(buildBuckets, index)
      val probeBucket = at(probeBuckets, index)
      if (probeBucket.length == 0) then emptyJoin
      else if (exceeds(buildBucket, conf)) then
        spillBucket(buildBucket, probeBucket, parentWidth, parallelism, conf)
      else joinOne(buildBucket, probeBucket)
    }

  def filesWrittenForTest: Long = filesWritten.get

  def lastDirectoryForTest: String = lastDirectory.get

  def openTablesForTest: Int = maxOpenTables.get

  def armProbeFailure(): Unit =
    probeFault.set(true)

  def resetForTest(): Unit =
    filesWritten.set(0L)
    probeFault.set(false)
    lastDirectory.set("")
    overBudgetBuckets.set(0)
    openTables.set(0)
    maxOpenTables.set(0)

  private def spillBucket(
      buildBucket: ColumnBatch,
      probeBucket: ColumnBatch,
      parentWidth: Int,
      parallelism: Int,
      conf: EngineConfig,
  ): ColumnBatch =
    val rows = buildBucket.length
    require(rows > 0, "a spilled join bucket needs a non-empty build")
    val parts = SpillStore.splitCount(rows, estimate(buildBucket), conf)
    val batchSize = conf.columnarBatchSize
    require(batchSize > 0, s"batch size must be positive, got $batchSize")
    val directory = SpillStore.directory(conf)
    lastDirectory.set(directory.toString)
    SpillStore.withSpill(directory, conf.spillMaxFiles, conf.spillMaxBytes) { store =>
      val buildPieces = partitionWithin(buildBucket, parentWidth, parts, parallelism)
      val probePieces = partitionWithin(probeBucket, parentWidth, parts, parallelism)
      require(
        buildPieces.length == parts && probePieces.length == parts,
        s"join spill produced ${buildPieces.length} build pieces and ${probePieces.length} probe pieces",
      )
      val files = buildPieces.map(piece => spillPiece(store, piece, batchSize))
      // The first over-budget bucket returns. The second throws here, after its files exist and
      // before any of its tables open. The store deletes those files on the way out.
      failIfArmed()
      val outputs = Vector.tabulate(parts) { part =>
        val buildPiece = readBuild(at(files, part), at(buildPieces, part))
        probePiece(buildPiece, at(probePieces, part), conf.spillBudgetBytes)
      }
      ColumnBatches.concat(outputs)
    }

  /** One file for a non-empty piece. Morsels of a large piece share that file. */
  private def spillPiece(
      store: SpillStore,
      piece: ColumnBatch,
      batchSize: Int,
  ): Option[SpillFile] =
    if (piece.length == 0) then None
    else Some(publish(store, ColumnBatches.slice(piece, batchSize).map(prepareMorsel)))

  private def publish(store: SpillStore, morsels: Vector[ColumnBatch]): SpillFile =
    val file = store.write(morsels)
    val _ = filesWritten.incrementAndGet()
    file

  private def readBuild(spilled: Option[SpillFile], resident: ColumnBatch): ColumnBatch =
    spilled match
      case Some(file) =>
        val batches = file.read()
        require(batches.nonEmpty, "a spilled build piece is empty")
        if (batches.length == 1) then at(batches, 0) else ColumnBatches.concat(batches)
      case None => resident

  private def probePiece(
      buildPiece: ColumnBatch,
      probePiece: ColumnBatch,
      budget: Long,
  ): ColumnBatch =
    val rows = buildPiece.length
    if (rows > 0) then
      val estimated = estimate(buildPiece)
      if (estimated > budget) then refusePiece(rows, estimated, budget)
    joinOne(buildPiece, probePiece)

  private def refusePiece(rows: Int, estimate: Long, budget: Long): Nothing =
    throw new IllegalStateException(
      s"$pieceLabel retains about $estimate bytes for $rows rows, " +
        s"above the budget of $budget bytes",
    )

  private def joinOne(build: ColumnBatch, probe: ColumnBatch): ColumnBatch =
    val now = openTables.incrementAndGet()
    val _ = maxOpenTables.updateAndGet(seen => math.max(seen, now))
    try joinKernel(build, probe)
    finally
      val _ = openTables.decrementAndGet()

  private def failIfArmed(): Unit =
    val seen = overBudgetBuckets.getAndIncrement()
    if (seen > 0 && probeFault.compareAndSet(true, false)) then
      throw new IllegalStateException(probeFailed)

  private def at[A](values: Vector[A], index: Int): A =
    values.lift(index).getOrElse {
      throw new IllegalArgumentException(s"missing partition $index")
    }

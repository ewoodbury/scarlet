package com.ewoodbury.scarlet.execution

/**
 * Pinned checksums, partition counts, and physical shapes for [[TestPlanParity]].
 *
 * Values were recorded on `1c2ed612` (#524) with `columnarExecution` on, two source partitions,
 * and `defaultPartitions = 4`. A later PR that changes a result, a gather-to-one-partition wide
 * sort or limit, or a physical shape must update this file deliberately. Wide hash joins and
 * groups emit one output partition per shuffle partition.
 */
private[execution] object PlanParityChecksums:

  val Filter: Long = 62364506L
  val Project: Long = 62363545L
  val Compute: Long = 65589386L
  val Join: Long = 1853927225121L
  val Group: Long = 1928061345L
  val Sort: Long = 59898958392L
  val Limit: Long = 2010571L

  val SourcePartitions: Int = 2
  val ShufflePartitions: Int = 4
  val GatheredPartitions: Int = 1

  val TypedFilterShape: String = "FilterValue(Scan)"
  val WideFilterShape: String = "WideFilter1(Scan)"
  val WideProjectShape: String = "WideProject(Scan)"
  val TypedComputeShape: String = "Project(Scan)"
  // 74: the build now runs Optimize, and the project folds into the compute the way SQL's does.
  val WideComputeShape: String = "WideCompute(Scan)"

  /** SQL fuses the select and the compute into one project. */
  val SqlComputeShape: String = "WideCompute(Scan)"
  val TypedJoinShape: String = "BroadcastJoin(Scan, Scan)"
  val WideJoinShape: String = "WideBroadcastJoin(Scan,Scan)"

  /**
   * The typed int count-sum is the kindless group now, so the typed group shape is the wide one.
   */
  val TypedGroupShape: String = "WideGroup(Scan)"
  val WideGroupShape: String = "WideGroup(Scan)"
  val SqlGroupShape: String = "WideProject(WideGroup(Scan))"
  val TypedSortShape: String = "SortByIntKey(Scan)"
  val WideSortShape: String = "WideSort(Scan)"

  /** A limit directly over a sort fuses into one Top-N node. */
  val WideLimitShape: String = "WideTopN(3,Scan)"

  val ScaleGroup1e5: Long = -6130942586053008909L
  val ScaleGroup1e6: Long = 6562167711509109020L
  val ScaleSort1e5: Long = -6438368688281754784L
  val ScaleSort1e6: Long = -421795162969513536L
  val ScaleJoin1e5: Long = -6495328433820716384L
  val ScaleJoin1e6: Long = -8326736819195479488L
  val ScaleGroupShape: String = "WideGroup(Scan)"
  val ScaleSortShape: String = "WideSort(Scan)"
  val ScaleJoinShape: String = "WideHashJoin(Scan,Scan)"

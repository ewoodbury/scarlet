package com.ewoodbury.scarlet.parquet.internal

import com.ewoodbury.scarlet.core.internal.MemoryScope

/**
 * Keeps the workers of one scan to as many as memory has room for. Each worker holds a dictionary
 * and a page of every column it reads, which for long text is many megabytes, and the arrays that
 * it decodes a chunk into. A worker may also leave between two row groups when little is left and
 * the pages of the workers are a good part of what is held. One always stays, so every scan ends.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[parquet] final class ScanRoom private (
    val workers: Int,
    each: Long,
    scope: Option[MemoryScope],
):
  private var active = workers

  /** Asked by a worker before each row group. False when it should stop and leave the rest. */
  def stays(): Boolean = synchronized {
    // Rows that the workers keep for the query stay when a worker leaves, so that frees nothing.
    val crowded = active > 1 && scope.exists { memory =>
      memory.free < memory.limit / 8L && active * each >= ScanRoom.goodPart(memory)
    }
    if crowded then active -= 1
    !crowded
  }

private[parquet] object ScanRoom:

  /**
   * The largest data page that a worker is expected to hold. Some writers put a whole column of a
   * row group into one page. Others write pages of one megabyte into much larger row groups.
   */
  private val PageBytes = 16L << 20

  /**
   * What a scan leaves for the rest of its query, however small the limit is. A join that spills
   * keeps up to a megabyte of rows for a file, and arrays to split them.
   */
  private val LeastElse = 2L << 20

  /** `whole` is for workers that decode all of a row group before they hand any of it over. */
  def of(
      meta: ParquetMeta.FileMeta,
      columns: Vector[Int],
      wanted: Int,
      whole: Boolean = false,
  ): ScanRoom =
    val scope = MemoryScope.current
    val each =
      if scope.isEmpty then 1L
      else
        meta.rowGroups.iterator.map(group => bytes(group, columns, whole)).foldLeft(1L)(math.max)
    val fitting = scope.fold(wanted.toLong) { memory =>
      // Few pages do no harm while something else holds the memory, unless they take most of what
      // is left.
      val few = math.min(goodPart(memory) - 1L, memory.free / 2L)
      math.max(memory.free - math.max(memory.limit / 4L, LeastElse), few) / each
    }
    new ScanRoom(math.max(math.min(fitting, wanted.toLong), 1L).toInt, each, scope)

  /** From here on the pages of the workers are a good part of the limit. */
  private def goodPart(memory: MemoryScope): Long = memory.limit / 8L

  /** What a reader of `columns` holds of one row group at a time. */
  private def bytes(
      group: ParquetMeta.RowGroupMeta,
      columns: Vector[Int],
      whole: Boolean,
  ): Long =
    val chunks = columns.flatMap(group.chunks.lift(_))
    // One page is also held as it is stored, while it is decompressed.
    val stored = chunks.iterator.map(_.totalCompressedSize).foldLeft(0L)(math.max)
    val decoded = if whole then chunks.iterator.map(_.totalUncompressedSize).sum else 0L
    PageSpares.working(chunks.size) + PageSpares.gathered(chunks.size) + decoded +
      math.min(stored, PageBytes) + chunks.iterator.map { chunk =>
        val coded = chunk.dictionaryPageOffset
          .filter(at => at > 0L && at < chunk.dataPageOffset)
          .fold(0L)(chunk.dataPageOffset - _)
        val growth = chunk.totalUncompressedSize.toDouble / math.max(chunk.totalCompressedSize, 1L)
        val dictionary = math.min((coded * growth).toLong, chunk.totalUncompressedSize)
        dictionary + math.min(chunk.totalUncompressedSize - dictionary, PageBytes)
      }.sum

package com.ewoodbury.scarlet.api

import com.ewoodbury.scarlet.core.*

/**
 * Sort transformations for [[Dataset]]. Mixed into [[Dataset]]; not a public type.
 */
private[scarlet] trait DatasetSorts[A]:
  self: Dataset[A] =>

  /**
   * Sorts by one int, long, string, date, timestamp, time, binary, or uuid column, then an
   * optional second of those kinds. Binary orders as unsigned bytes, shorter prefix first. Uuid
   * orders the most significant long as unsigned, then the least significant long as unsigned.
   */
  private[scarlet] def sortColumn(ordinal: Int, descending: Boolean, second: Option[Int] = None)(
      using ev: A =:= Row,
  ): Dataset[Row] =
    val fields = WideFields.known(DatasetErasure.widePlan(plan)).getOrElse {
      throw new IllegalArgumentException("sort needs a wide schema")
    }
    acceptSort(fields, ordinal)
    second.foreach(next => acceptSort(fields, next))
    val keys = second match
      case Some(next) => Vector(SortKey(ordinal, descending), SortKey(next, false))
      case None => Vector(SortKey(ordinal, descending))
    Dataset(
      WideRel.map(DatasetErasure.widePlan(plan))(rel => Rel.Sort(rel, keys)),
    )

  private def acceptSort(fields: Vector[ColumnField], ordinal: Int): Unit =
    val field = fields.lift(ordinal).getOrElse {
      throw new IllegalArgumentException(s"column $ordinal outside width ${fields.size}")
    }
    field.kind match
      case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Utf8 | ColumnKind.Date |
          ColumnKind.Timestamp | ColumnKind.Time | ColumnKind.Binary | ColumnKind.Uuid =>
        ()
      case other =>
        throw new IllegalArgumentException(s"sort column ${field.name} is $other")

  /**
   * Transformation: Sorts the collection by the specified key function, requiring a shuffle
   * operation. Returns a new Dataset representing the sorted data. Does not trigger computation.
   */
  def sortBy[B](keyFunc: A => B)(using ordering: Ordering[B]): Dataset[A] =
    Dataset(Plan.SortByOp(this.plan, keyFunc, ordering))

  /**
   * Sorts `(Int, Int)` pairs ascending by column 0. Stores [[com.ewoodbury.scarlet.core.Rel.Sort]]
   * of kind [[com.ewoodbury.scarlet.core.SortKind.IntKey]]. Generic [[sortBy]] stays an opaque
   * [[com.ewoodbury.scarlet.core.Plan.SortByOp]] and runs on the row path. A scan of int pairs
   * lowers to a columnar rank split. An int-pair filter, including a stack of one, sorts the
   * survivor index and does not gather first. One int-pair project, one `mapIntKey`, or one
   * `filterKeys` or `filterValues` immediately above that map, on that scan or filter stack lowers
   * too. Neither function is read. A null input key stays null, is not passed to `mapIntKey` or a
   * key predicate, and orders as zero. A second slot, a whole-row filter above that map, a second
   * map, `mapValues`, and any other child stay on the row path. A null `Int` key orders as zero
   * and the row is retained. This matches `sortBy(_._1)` and is not a null-safe ordering. A key or
   * value filter drops a null in that column before the sort, while the row path unboxes the null
   * to `0`. Over the budget, with spill on, the survivor index is spilled and dropped rows are not
   * written. At or under the budget, and whenever spill is off, the in-memory split runs and
   * writes nothing.
   */
  private[scarlet] def sortByIntKey(using ev: A =:= (Int, Int)): Dataset[(Int, Int)] =
    Dataset(TypedSort.plan(DatasetErasure.kvPlan(plan), SortKind.IntKey))

  /**
   * Sorts `(Int, Int)` pairs by column 1 descending, then column 0 ascending. Stores
   * [[com.ewoodbury.scarlet.core.Rel.Sort]] of kind
   * [[com.ewoodbury.scarlet.core.SortKind.IntValueDesc]]. Generic [[sortBy]] stays an opaque
   * [[com.ewoodbury.scarlet.core.Plan.SortByOp]] and runs on the row path. A scan of int pairs, or
   * a filter chain over one, lowers. One `mapIntKey`, and one `filterKeys` or `filterValues`
   * immediately above it, lower too. One int-pair project on that scan or filter stack lowers. One
   * int `mapValues` on that scan or filter stack lowers. Neither function is read. A null value
   * stays null and is not passed to `mapValues`. `take(n)` is a bounded heap of `n` rows when `n`
   * is below the live row count, and the full sort when `n` covers every live row. Collect is that
   * same full order. A second map, a slot above that project or above `mapValues`, a second slot,
   * a whole-row filter, an aggregate, or a join under the sort stays on the row path. A null value
   * or key orders as zero and stays null. Ties keep input order.
   */
  private[scarlet] def sortByIntValueDesc(using ev: A =:= (Int, Int)): Dataset[(Int, Int)] =
    Dataset(TypedSort.plan(DatasetErasure.kvPlan(plan), SortKind.IntValueDesc))

  /**
   * Sorts `(Long, Long)` pairs ascending by column 0. Stores
   * [[com.ewoodbury.scarlet.core.Rel.Sort]] of kind
   * [[com.ewoodbury.scarlet.core.SortKind.LongKey]]. Generic [[sortBy]] stays an opaque
   * [[com.ewoodbury.scarlet.core.Plan.SortByOp]] and runs on the row path. A scan of long pairs,
   * or key and value filters over that scan, lowers to a columnar rank split. Those filters sort
   * the survivor index. A long-pair row filter does the same, including a stack of one. One
   * long-pair project on that scan or filter stack lowers too. One key or value filter immediately
   * above that project lowers too. Neither function is read. `mapValues`, a second map, a second
   * slot, a whole-row filter above that project, and any other map, aggregate, or join under the
   * sort stay on the row path, as does a filter, join, aggregate, or projection above the sort. A
   * null `Long` key orders as zero and the row is retained. This matches `sortBy(_._1)` and is not
   * a null-safe ordering. Over the budget, with spill on, a survivor index is spilled and dropped
   * rows are not written. A dense input still writes one sorted run per partition and merges
   * `spillFanIn` at a time. One input partition is still sorted in memory. At or under the budget,
   * and whenever spill is off, the in-memory split runs and writes nothing.
   */
  private[scarlet] def sortByLongKey(using ev: A =:= (Long, Long)): Dataset[(Long, Long)] =
    Dataset(TypedSort.plan(DatasetErasure.kvPlan(plan), SortKind.LongKey))

  /**
   * Sorts `(String, Int)` pairs ascending by column 0. Stores
   * [[com.ewoodbury.scarlet.core.Rel.Sort]] of kind
   * [[com.ewoodbury.scarlet.core.SortKind.StringKey]]. Generic [[sortBy]] stays an opaque
   * [[com.ewoodbury.scarlet.core.Plan.SortByOp]] and runs on the row path. A scan of string pairs,
   * or key and value filters over that scan, lowers to a columnar rank split. Those filters sort
   * the survivor index. A whole-row string filter does the same, including a stack of one. A map,
   * aggregate, or join under the sort stays on the row path, as does a filter, join, aggregate, or
   * projection above it. A present key orders by `String.compareTo` (UTF-16 code units). A null
   * key orders as `""` and stays null. Ties keep input order. This matches
   * `sortBy(pair => if (pair._1 == null) "" else pair._1)`. Over the budget, with spill on, a
   * survivor index is spilled and dropped rows are not written. A dense input still writes one
   * sorted run per partition and merges `spillFanIn` at a time. One input partition is still
   * sorted in memory. At or under the budget, and whenever spill is off, the in-memory split runs
   * and writes nothing.
   */
  private[scarlet] def sortByStringKey(using ev: A =:= (String, Int)): Dataset[(String, Int)] =
    Dataset(TypedSort.plan(DatasetErasure.kvPlan(plan), SortKind.StringKey))

  /**
   * Sorts `(Long, Long)` pairs by column 1 descending, then column 0 ascending. Stores
   * [[com.ewoodbury.scarlet.core.Rel.Sort]] of kind
   * [[com.ewoodbury.scarlet.core.SortKind.LongValueDesc]]. Generic [[sortBy]] stays on the row
   * path. A scan, filters over that scan, one long-pair project, one key or value filter above
   * that project, or one `mapValues` on that scan or filter stack lowers. Neither function is
   * read. A second map, a slot above `mapValues`, a second slot, and a whole-row filter above the
   * project stay on the row path. A null orders as zero and stays null. Ties keep input order.
   */
  private[scarlet] def sortByLongValueDesc(using ev: A =:= (Long, Long)): Dataset[(Long, Long)] =
    Dataset(TypedSort.plan(DatasetErasure.kvPlan(plan), SortKind.LongValueDesc))

  /**
   * Sorts `(String, Int)` pairs by the int value descending, then the string key ascending. Stores
   * [[com.ewoodbury.scarlet.core.Rel.Sort]] of kind
   * [[com.ewoodbury.scarlet.core.SortKind.StringValueDesc]]. Generic [[sortBy]] stays on the row
   * path. A scan, filters over that scan, one string-pair project, one key or value filter above
   * that project, or one `mapValues` on that scan or filter stack lowers. Neither function is
   * read. A second map, a slot above `mapValues`, a second slot, and a whole-row filter above the
   * project stay on the row path. A present key orders by `String.compareTo`. A null key orders as
   * `""` and stays null. A null value orders as zero and stays null. Ties keep input order.
   */
  private[scarlet] def sortByStringValueDesc(using
      ev: A =:= (String, Int),
  ): Dataset[(String, Int)] =
    Dataset(TypedSort.plan(DatasetErasure.kvPlan(plan), SortKind.StringValueDesc))

  /**
   * Sorts `(Int, Long)` ascending by the int key. A null key orders as zero and stays null. A null
   * long stays null. The widening, or filters of it, lowers. A second map stays on the row path.
   * Generic [[sortBy]] stays on the row path.
   */
  private[scarlet] def sortByIntLongKey(using ev: A =:= (Int, Long)): Dataset[(Int, Long)] =
    Dataset(TypedSort.plan(DatasetErasure.kvPlan(plan), SortKind.IntLongKey))

  /**
   * Sorts `(Int, Long)` by the long value descending, then the int key ascending. A null long
   * orders as zero and stays null. One `Long => Long` map of the widening lowers. A filter above
   * that map stays on the row path. Generic [[sortBy]] stays on the row path.
   */
  private[scarlet] def sortByIntLongValueDesc(using ev: A =:= (Int, Long)): Dataset[(Int, Long)] =
    Dataset(TypedSort.plan(DatasetErasure.kvPlan(plan), SortKind.IntLongValueDesc))

package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.*
import com.ewoodbury.scarlet.core.{AggKind, IntPairArrays}
import com.ewoodbury.scarlet.execution.schema.KernelChoice

import Executor.{Columns, interpretAt}
import RunNarrow.{longPairsOf, pairsOf}

/**
 * Aggregate run arms of [[Executor]]: [[run]] picks the kernel each lowered [[PhysicalOp.Agg]]
 * runs; the reduce, group, keys-of-group, and count-and-sum arms follow.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Any",
    "org.wartremover.warts.AsInstanceOf",
    "org.wartremover.warts.Throw",
  ),
)
private[execution] object RunAggregate:

  def run(
      op: PhysicalOp,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Columns = op match
    case PhysicalOp.Agg(
          PhysicalOp.Exchange(child),
          AggForm.HashAggregate(_),
          AggKind.ReduceByKey(fn),
        ) =>
      val reduceFunc = fn.asInstanceOf[(Any, Any) => Any]
      ExecutionRoute.reduceArm(child, reduceFunc) match
        case ExecutionRoute.Arm.IntLongReduce =>
          IntLongReduce.columns(
            child,
            reduceFunc,
            selectedPartition,
            preserveAbsence,
            ordinals,
          )
        case ExecutionRoute.Arm.IntHashAggregate =>
          RunAggregate.intByKey(
            child,
            reduceFunc,
            selectedPartition,
            preserveAbsence,
            ordinals,
          )
    case PhysicalOp.Agg(
          PhysicalOp.Exchange(child),
          AggForm.LongHashAggregate,
          AggKind.ReduceByKey(fn),
        ) =>
      val reduceFunc = fn.asInstanceOf[(Any, Any) => Any]
      RunAggregate.longByKey(
        child,
        reduceFunc,
        selectedPartition,
        preserveAbsence,
        ordinals,
      )
    case PhysicalOp.Agg(
          PhysicalOp.Exchange(child),
          AggForm.StringHashAggregate,
          AggKind.ReduceByKey(fn),
        ) =>
      val reduceFunc = fn.asInstanceOf[(Any, Any) => Any]
      RunAggregate.stringByKey(
        child,
        reduceFunc,
        selectedPartition,
        preserveAbsence,
        ordinals,
      )
    case PhysicalOp.Agg(PhysicalOp.Exchange(child), AggForm.GroupByKey, AggKind.GroupByKey) =>
      // Boundary guard: take refuses a group, so a selector never reaches this arm.
      require(selectedPartition.isEmpty, "a partition selector cannot run an aggregate")
      child match
        case _: PhysicalOp.IntLongMapValue =>
          IntLongGroup.columns(child, preserveAbsence, ordinals)
        case _ =>
          RunAggregate.groupColumns(child, selectedPartition, preserveAbsence, ordinals)
    case PhysicalOp.Agg(
          PhysicalOp.TypedJoin(
            PhysicalOp.Exchange(leftOp),
            PhysicalOp.Exchange(rightOp),
            KernelChoice.HashJoin,
            _,
            _,
          ),
          AggForm.CountByKey,
          AggKind.CountByKey,
        ) =>
      // Every hint that lowers to a hash join of two exchanges runs here.
      // The sides are already exchanged. There is no user project, so the count is the join key.
      require(selectedPartition.isEmpty, "a partition selector cannot run an aggregate")
      JoinCountByKey.columns(leftOp, rightOp, preserveAbsence, ordinals)
    case PhysicalOp.Agg(PhysicalOp.Exchange(child), AggForm.CountByKey, AggKind.CountByKey) =>
      ExecutionRoute.countArm(child) match
        case ExecutionRoute.CountArm.IntLong =>
          IntLongCount.columns(
            child,
            selectedPartition,
            preserveAbsence,
            ordinals,
          )
        case ExecutionRoute.CountArm.IntPairs | ExecutionRoute.CountArm.LongPairs |
            ExecutionRoute.CountArm.StringPairs =>
          RunCount.columns(child, selectedPartition, preserveAbsence, ordinals)
    case op if CountSumColumns.accepts(op) =>
      CountSumColumns.dispatch(op, selectedPartition, preserveAbsence, ordinals)
    case op if ExtremumColumns.accepts(op) =>
      ExtremumColumns.dispatch(op, selectedPartition, preserveAbsence, ordinals)
    case PhysicalOp.Agg(
          PhysicalOp.Exchange(child),
          AggForm.IntLongHashAggregate,
          AggKind.ReduceByKey(fn),
        ) =>
      val reduceFunc = fn.asInstanceOf[(Any, Any) => Any]
      IntLongBinColumns.columns(
        child,
        reduceFunc,
        selectedPartition,
        preserveAbsence,
        ordinals,
      )
    case _ =>
      throw new IllegalStateException(
        s"no interpreter arm for ${op.shape}",
      )

  /**
   * `reduceByKey` for int pairs, long pairs, and string pairs.
   *
   * A slot-filter stack on an int or string child partial-reduces survivor ids, including a stack
   * of one. A long key, value, or row stack folds those predicates into the partial table and does
   * not build the index. An owned long-pair source is read in place. A boxed source is still
   * encoded, which is what keeps a null key. An int-pair row filter and a whole-row string filter
   * still use the index. The exchange sees dense partials. An int-pair [[PhysicalOp.Project]] is
   * reduced from that project's input morsels. The interpreter's adapter runs on every row, and a
   * present projected key and value are inserted into the [[HashReduce]] table. The pair batch is
   * not published, and [[HashReduce.byKey]] is not called. The function is not inspected. A null
   * projected key is dropped. A null projected value stays a null group until another value
   * arrives, and a later combine unboxes that null to `0`. One [[Plan.FilterKeysOp]] or
   * [[Plan.FilterValuesOp]] directly above that project applies the slot to the projected pair and
   * still does not publish. A key predicate is not called on a null projected key. A value
   * predicate is not called on a null projected value. A key slot that keeps the key keeps a null
   * value as a null group. A value slot does not create a group from that null. A second slot, a
   * whole-row filter, and a second map stay on the published selection path. A long slot above a
   * long project has its own arm. A string slot-above is [[stringByKey]]. An int
   * [[PhysicalOp.MapKey]] is reduced from that map's source morsels. Each present key is passed to
   * the `Int => Int` witness. A null key is not passed and is not inserted. A null value stays a
   * null group. That pair batch is not published, and [[HashReduce.byKey]] is not called. One
   * [[Plan.FilterKeysOp]] or [[Plan.FilterValuesOp]] directly above that map applies the slot
   * after the witness and still does not publish. A null input key is not passed to the witness or
   * to a key predicate. A value predicate still sees that row. A null mapped key is dropped. A
   * null value on a kept key stays a null group. A value slot does not keep that null. A second
   * slot, a whole-row filter, and a second map stay off this arm. A long-pair
   * [[PhysicalOp.Project]] is reduced from that project's input morsels. The interpreter's adapter
   * runs on every row, and a present projected key and value are inserted into the
   * [[LongHashReduce]] table. A null projected key is dropped. A null projected value stays a null
   * group until another value arrives, and a later combine unboxes that null to `0`. The pair
   * batch is not published, and [[LongHashReduce.byKey]] is not called. The function is not
   * inspected. One [[Plan.FilterKeysOp]] or [[Plan.FilterValuesOp]] directly above that project
   * applies the slot to the projected pair and still does not publish. A key predicate is not
   * called on a null projected key. A null projected value stays a null group, and a value
   * predicate is not called on it. A second slot, a whole-row filter, and a second map stay off
   * this arm. A string project stays on its own arm. A scan and a non-pair child stay on the dense
   * reduce. The `None` path is the only one that interprets a child the fold did not already scan.
   */

  def intByKey[V](
      child: PhysicalOp,
      reduceFunc: (V, V) => V,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Columns =
    // Boundary guard: take refuses an aggregate, so a selector never reaches this arm.
    require(selectedPartition.isEmpty, "a partition selector cannot run an aggregate")
    // Named erasure boundary. Grouped pair reduction declares `(Int, Int) => Int`.
    @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
    val op = reduceFunc.asInstanceOf[(Int, Int) => Int]
    // A slot-filter stack scans survivor ids, including one filter. An int key map, one int slot
    // above that map, an int-pair project, and one int slot above that project each reduce from
    // the input morsels and do not publish. The `None` path interprets any other child.
    val binOp: HashReduce.IntBinOp = (left: Int, right: Int) => op(left, right)
    val in = KeyedIn.at(child, selectedPartition, preserveAbsence, ordinals)
    import in.{batchSize, width, workers}
    val reduced = reduceAboveMapped(in, binOp)
      .orElse(reduceMapped(in, binOp))
      .orElse(reduceProjected(in, binOp))
      .orElse(reduceAboveProject(in, binOp))
      .getOrElse {
        in.select match
          case Some(parts) =>
            HashReduce.byKeySelected(parts, width, workers, batchSize, binOp)
          case None =>
            HashReduce.byKey(
              pairsOf(in.interpret),
              width,
              workers,
              batchSize,
              binOp,
            )
      }
    Columns.Pairs(reduced)

  /**
   * One [[Plan.MapIntKeyOp]]. The source under the key map is interpreted, then each morsel is
   * reduced through [[MappedKeyReduce]]. `None` when this child is not that map. A null key is not
   * passed to the witness. A null value stays a null group. [[HashReduce.byKey]] is not called.
   * [[MapIntKey.columns]] is not called.
   */
  private def reduceMapped(in: KeyedIn, binOp: HashReduce.IntBinOp): Option[Vector[ColumnBatch]] =
    import in.*
    child match
      case PhysicalOp.MapKey(under, fn) if KeyedPeel.intPairs(child) =>
        val columns =
          KeyedPeel.nullPairs("reduceByKey")(
            interpretAt(under, selectedPartition, preserveAbsence, ordinals),
          )
        columns match
          case Columns.Pairs(batches) if batches.nonEmpty =>
            Some(MappedKeyReduce.reduce(batches, fn, width, workers, batchSize, binOp))
          case Columns.Pairs(_) =>
            throw new IllegalStateException("columnar pairs have no partitions")
          case _ =>
            throw new IllegalStateException("mapped key reduce expected int pairs")
      case _ => None

  /**
   * One key or value slot directly above one [[Plan.MapIntKeyOp]]. The map's input is interpreted,
   * then each morsel is reduced through [[MappedAboveReduce]]. `None` when a second map sits under
   * the key map, or when the step is not one int key or value. A null input key is not passed to
   * the witness or to a key predicate. A value predicate still sees that row. A null mapped key is
   * dropped. A null value on a kept key stays a null group. [[HashReduce.byKey]] is not called.
   * [[MapIntKey.columns]] is not called.
   */
  private def reduceAboveMapped(
      in: KeyedIn,
      binOp: HashReduce.IntBinOp,
  ): Option[Vector[ColumnBatch]] =
    import in.*
    val matched = KeyedPeel.underSlot(child).collect {
      case PhysicalOp.MapKey(under, fn) if KeyedPeel.intPairs(child) =>
        (under, fn)
    }
    matched.flatMap { (under, fn) =>
      if (KeyedPeel.deeperMap(under)) then None
      else
        KeyedPeel.oneIntSlot(child).map { step =>
          val columns =
            KeyedPeel.nullPairs("reduceByKey")(
              interpretAt(under, selectedPartition, preserveAbsence, ordinals),
            )
          columns match
            case Columns.Pairs(batches) if batches.nonEmpty =>
              MappedAboveReduce.reduce(batches, fn, step, width, workers, batchSize, binOp)
            case Columns.Pairs(_) =>
              throw new IllegalStateException("columnar pairs have no partitions")
            case _ =>
              throw new IllegalStateException("mapped key reduce expected int pairs")
        }
    }

  /**
   * One pair [[Plan.MapOp]]. The input of the project is interpreted, then each morsel is reduced
   * through [[IntPairProject.visitPairs]]. `None` when this child is not that project. A null key
   * and a null value are passed to the adapter. A null projected key is dropped. A null projected
   * value stays a null group until another value arrives. [[HashReduce.byKey]] is not called.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Any"))
  private def reduceProjected(
      in: KeyedIn,
      binOp: HashReduce.IntBinOp,
  ): Option[Vector[ColumnBatch]] =
    import in.*
    child match
      case PhysicalOp.Project(under, fn) if KeyedPeel.intPairs(child) =>
        val adapted = IntPairProject.adapt(fn)
        val columns =
          KeyedPeel.nullPairs("reduceByKey")(
            interpretAt(under, selectedPartition, preserveAbsence, ordinals),
          )
        columns match
          case Columns.Pairs(batches) if batches.nonEmpty =>
            Some(
              ProjectedPairReduce.reduce(batches, adapted, width, workers, batchSize, binOp),
            )
          case Columns.Pairs(_) =>
            throw new IllegalStateException("columnar pairs have no partitions")
          case _ =>
            throw new IllegalStateException("pair project reduce expected int pairs")
      case _ => None

  /**
   * One key or value slot directly above one int-pair project. The project's input is interpreted,
   * then each morsel is reduced through [[IntPairProject.visitFiltered]]. `None` when a second map
   * sits under the project, or when the step is not one int key or value. A null key and a null
   * value are passed to the adapter. A null projected key is dropped and the key predicate is not
   * called. A null projected value stays a null group, and the value predicate is not called.
   * [[HashReduce.byKey]] is not called.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Any"))
  private def reduceAboveProject(
      in: KeyedIn,
      binOp: HashReduce.IntBinOp,
  ): Option[Vector[ColumnBatch]] =
    import in.*
    val matched = KeyedPeel.underSlot(child).collect {
      case PhysicalOp.Project(under, fn) if KeyedPeel.intPairs(child) =>
        (under, fn)
    }
    matched.flatMap { (under, fn) =>
      if (KeyedPeel.deeperMap(under)) then None
      else
        KeyedPeel.oneIntSlot(child).map { step =>
          val adapted = IntPairProject.adapt(fn)
          val columns =
            KeyedPeel.nullPairs("reduceByKey")(
              interpretAt(under, selectedPartition, preserveAbsence, ordinals),
            )
          columns match
            case Columns.Pairs(batches) if batches.nonEmpty =>
              ProjectedAboveReduce.reduce(
                batches,
                adapted,
                step,
                width,
                workers,
                batchSize,
                binOp,
              )
            case Columns.Pairs(_) =>
              throw new IllegalStateException("columnar pairs have no partitions")
            case _ =>
              throw new IllegalStateException("pair project reduce expected int pairs")
        }
    }

  /**
   * One key or value slot directly above one long-pair project. The project's input is
   * interpreted, then each morsel is reduced through [[LongPairProject.visitFiltered]]. `None`
   * when a second map sits under the project, or when the step is not one long key or value. A
   * null key and a null value are passed to the adapter. A null projected key is dropped and the
   * key predicate is not called. A null projected value is a null group when the slot keeps the
   * key, and a value predicate is not called. [[LongHashReduce.byKey]] is not called.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Any"))
  private def reduceAboveProjectedLong(
      in: KeyedIn,
      binOp: LongHashReduce.LongBinOp,
  ): Option[Vector[ColumnBatch]] =
    import in.*
    val matched = KeyedPeel.underSlot(child).collect {
      case PhysicalOp.Project(under, fn) if KeyedPeel.longPairs(child) =>
        (under, fn)
    }
    matched.flatMap { (under, fn) =>
      if (KeyedPeel.deeperMap(under)) then None
      else
        KeyedPeel.oneLongSlot(child).flatMap { step =>
          // The stack under the project is applied per morsel. Interpreting it first compacts
          // every morsel of a full partition into a partition-sized column.
          val underSteps = PredicatePlan.compile(under) match
            case None => Some(Vector.empty[Selection.Step])
            case Some(compiled) => PredicatePlan.selectionSteps(compiled)
          underSteps.map { steps =>
            val sourceOp = PredicatePlan.childOf(under)
            val adapted = LongPairProject.adapt(fn)
            val columns =
              KeyedPeel.nullPairs("reduceByKey")(
                interpretAt(sourceOp, selectedPartition, preserveAbsence, ordinals),
              )
            columns match
              case Columns.LongPairs(batches) if batches.nonEmpty =>
                ProjectedLongAboveReduce.reduce(
                  batches,
                  adapted,
                  steps,
                  step,
                  width,
                  workers,
                  batchSize,
                  binOp,
                )
              case Columns.LongPairs(_) =>
                throw new IllegalStateException("columnar pairs have no partitions")
              case _ =>
                throw new IllegalStateException("pair project reduce expected long pairs")
          }
        }
    }

  /**
   * One long-pair [[Plan.MapOp]]. The input of the project is interpreted, then each morsel is
   * reduced through [[LongPairProject.visitPairs]]. `None` when this child is not that project. A
   * filter above it has its own arm. A null key and a null value are passed to the adapter. A null
   * projected key is dropped. A null projected value is a null group. [[LongHashReduce.byKey]] is
   * not called.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Any"))
  private def reduceProjectedLong(
      in: KeyedIn,
      binOp: LongHashReduce.LongBinOp,
  ): Option[Vector[ColumnBatch]] =
    import in.*
    child match
      case PhysicalOp.Project(under, fn) if KeyedPeel.longPairs(child) =>
        val adapted = LongPairProject.adapt(fn)
        val columns =
          KeyedPeel.nullPairs("reduceByKey")(
            interpretAt(under, selectedPartition, preserveAbsence, ordinals),
          )
        columns match
          case Columns.LongPairs(batches) if batches.nonEmpty =>
            Some(
              ProjectedLongPairReduce.reduce(batches, adapted, width, workers, batchSize, binOp),
            )
          case Columns.LongPairs(_) =>
            throw new IllegalStateException("columnar pairs have no partitions")
          case _ =>
            throw new IllegalStateException("pair project reduce expected long pairs")
      case _ => None

  def longByKey[V](
      child: PhysicalOp,
      reduceFunc: (V, V) => V,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Columns =
    // Boundary guard: take refuses an aggregate, so a selector never reaches this arm.
    require(selectedPartition.isEmpty, "a partition selector cannot run an aggregate")
    // Named erasure boundary. Grouped long-pair reduction declares `(Long, Long) => Long`.
    @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
    val op = reduceFunc.asInstanceOf[(Long, Long) => Long]
    // One long slot above a long-pair project, and the project itself, each reduce from the input
    // morsels and do not publish. A long key, value, or row stack folds the predicates into the
    // partial table. Two or more key or value slots above one long `mapValues` are not that fold:
    // they call [[LongHashReduce.byKeySelected]]. The index path remains for a stack the fold does
    // not admit. The `None` path is the only one that interprets a child the fold did not already
    // scan. The same plan function keeps one adapter, so a retained partial table accepts the next
    // collect.
    val binOp = longBinOp(op)
    val in = KeyedIn.at(child, selectedPartition, preserveAbsence, ordinals)
    import in.{batchSize, width, workers}
    val reduced = reduceAboveProjectedLong(in, binOp)
      .orElse(reduceProjectedLong(in, binOp))
      .orElse(foldLong(in, binOp))
      .getOrElse {
        in.select match
          case Some(parts) =>
            LongHashReduce.byKeySelected(parts, width, workers, batchSize, binOp)
          case None =>
            LongHashReduce.byKey(
              longPairsOf(
                in.interpret,
              ),
              width,
              workers,
              batchSize,
              binOp,
            )
      }
    Columns.LongPairs(reduced)

  /**
   * Scan the child under the filter stack once and fold `steps` into the partial table. `None`
   * when the stack is not a long key, value, or row selection, and when two or more key or value
   * slots sit on one [[PhysicalOp.MapValue]]. That map stack is [[LongHashReduce.byKeySelected]].
   * The caller then keeps the index path, which interprets that child itself. An owned long-pair
   * scan is not encoded first.
   */
  private def foldLong(in: KeyedIn, binOp: LongHashReduce.LongBinOp): Option[Vector[ColumnBatch]] =
    import in.*
    if (FilterChain.twoOrMoreSlotsAboveMapValue(child)) then None
    else
      longSteps(child, ordinals).map { steps =>
        val underOp = PredicatePlan.childOf(child)
        val batches = sharedLongPairs(underOp, selectedPartition, ordinals).getOrElse(
          longPairsOf(
            interpretAt(underOp, selectedPartition, preserveAbsence, ordinals),
          ),
        )
        FoldedLongReduce.reduce(batches, steps, width, workers, batchSize, binOp)
      }

  /**
   * Owned long-pair partitions for an in-place fold. `None` when the child is not that scan, a
   * selector asked for one partition, or the demand is a single column. A boxed partition stays on
   * the encoder.
   */
  private def sharedLongPairs(
      op: PhysicalOp,
      selectedPartition: Option[Int],
      ordinals: Set[Int],
  ): Option[Vector[ColumnBatch]] =
    if (selectedPartition.nonEmpty) then None
    else if (ordinals.size == 1 && (ordinals.contains(0) || ordinals.contains(1))) then None
    else
      op match
        case PhysicalOp.Scan(PhysicalOp.Kind.LongPairs, partitions) =>
          SourceEncode.shareOwnedLongPairs(partitions)
        case _ => None

  /**
   * One adapter per plan function. A fresh lambda on every collect would miss the retained table,
   * because reuse requires the same operator instance. The plan holds `op`, so the weak key dies
   * with the plan. The adapter does not keep the key alive.
   */
  private val longOpLock = new Object
  private val longOps =
    new java.util.WeakHashMap[(Long, Long) => Long, LongHashReduce.LongBinOp]

  private def longBinOp(op: (Long, Long) => Long): LongHashReduce.LongBinOp =
    longOpLock.synchronized {
      Option(longOps.get(op)).getOrElse {
        val created: LongHashReduce.LongBinOp = (left, right) => op(left, right)
        longOps.put(op, created)
        created
      }
    }

  /** Long selection steps, in source order. Empty and non-long stacks are `None`. */
  private def longSteps(
      child: PhysicalOp,
      ordinals: Set[Int],
  ): Option[List[Selection.Step]] =
    PredicatePlan.compile(child).flatMap { compiled =>
      PredicatePlan
        .selectionSteps(PredicatePlan.encoded(compiled, ordinals))
        .map(_.toList)
        .filter(FoldedLongReduce.admits)
    }

  /**
   * One key or value slot directly above one string-pair project. The project's input is
   * interpreted, then each morsel is reduced through [[StringPairProject.visitReduced]]. `None`
   * when a second map sits under the project, when the step is not one string key or int value, or
   * when the project is not on a scan or a string-pair filter stack. A null key and a null value
   * are passed to the adapter. A null projected key is dropped and the key predicate is not
   * called. A null projected value throws [[ColumnarFallback]]. [[StringHashReduce.byKey]] is not
   * called. A second slot, a whole-row filter, a second map, and a bare project are `None`.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Any"))
  private def reduceAboveProjectedString(
      in: KeyedIn,
      op: (Int, Int) => Int,
  ): Option[Vector[ColumnBatch]] =
    import in.*
    val matched = KeyedPeel.underSlot(child).collect {
      case project @ PhysicalOp.Project(under, fn) if StringPairSlot.oneProject(project) =>
        (under, fn)
    }
    matched.flatMap { (under, fn) =>
      if (KeyedPeel.deeperMap(under)) then None
      else
        KeyedPeel.oneStringSlot(child).map { step =>
          val adapted = StringPairProject.adapt(fn)
          val columns =
            KeyedPeel.nullPairs("reduceByKey")(
              interpretAt(under, selectedPartition, preserveAbsence, ordinals),
            )
          columns match
            case Columns.StringPairs(batches) =>
              ProjectedStringAboveReduce.reduce(
                batches,
                adapted,
                step,
                width,
                workers,
                batchSize,
                op,
              )
            case _ =>
              throw new IllegalStateException("pair project reduce expected string pairs")
        }
    }

  /**
   * String `reduceByKey`. One key or value slot directly above one string-pair project reduces
   * from that project's input and does not publish the pair batch. A null input key is passed to
   * the adapter. A null projected key is dropped and the key predicate is not called. A present
   * projected key and int value are inserted into [[StringHashReduce]]. A null projected value
   * throws [[ColumnarFallback]]. `""` is present. `"é"` and `"e\u0301"` stay distinct. A second
   * slot above that project does not lower. A whole-row filter, a second map, and a bare project
   * stay on the published interpret path, which calls [[StringHashReduce.byKey]]. Two or more
   * slots above one string `mapValues` call [[StringHashReduce.byKeySelected]].
   */
  def stringByKey[V](
      child: PhysicalOp,
      reduceFunc: (V, V) => V,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Columns =
    // Boundary guard: take refuses an aggregate, so a selector never reaches this arm.
    require(selectedPartition.isEmpty, "a partition selector cannot run an aggregate")
    // Named erasure boundary. Grouped string-pair reduction declares `(Int, Int) => Int`.
    @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
    val op = reduceFunc.asInstanceOf[(Int, Int) => Int]
    val in = KeyedIn.at(child, selectedPartition, preserveAbsence, ordinals)
    import in.{batchSize, width, workers}
    val reduced =
      reduceAboveProjectedString(in, op)
    reduced match
      case Some(batches) => Columns.StringPairs(batches)
      case None =>
        in.select match
          case Some(parts) =>
            StringPairWalk.refuseSelectedNullValues(parts)
            Columns.StringPairs(
              StringHashReduce.byKeySelected(parts, width, workers, batchSize, op),
            )
          case None =>
            val batches = StringPairWalk.batches(
              interpretAt(
                child,
                selectedPartition,
                preserveAbsence,
                ordinals,
              ),
            )
            StringPairWalk.refuseNullValues(batches)
            Columns.StringPairs(StringHashReduce.byKey(batches, width, workers, batchSize, op))

  /**
   * Int, long, and string `groupByKey`.
   *
   * A key, value, or row filter on an int pair, a long pair, or a string pair scatters survivor
   * ids, including a stack of one. Long-pair `groupByKey` does not read that index, so a whole-row
   * filter and a key or value filter both still reach the dense exchange. A null value on a
   * present key stays in the group. Spill still refuses that null before a file is opened. The
   * `None` path is the only one that interprets a child that did not publish a
   * [[com.ewoodbury.scarlet.columnar.Selected]].
   */

  def groupColumns(
      child: PhysicalOp,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Columns =
    val width = ColumnarPlanner.shuffleWidth
    val workers = ColumnarPlanner.parallelism
    ExecutionRoute.requirePair(child, "groupByKey") match
      case ExecutionRoute.PairArm.IntPairs =>
        FilterChain.selected(
          child,
          selectedPartition,
          preserveAbsence,
          ordinals,
        ) match
          case Some(parts) =>
            Columns.GroupedInts(GroupByKey.int32Selected(parts, width, workers))
          case None =>
            val pairs = RunNarrow.pairsOf(
              Executor.interpretAt(
                child,
                selectedPartition,
                preserveAbsence,
                ordinals,
              ),
            )
            Columns.GroupedInts(GroupByKey.int32(pairs, width, workers))
      case ExecutionRoute.PairArm.StringPairs =>
        FilterChain.selected(
          child,
          selectedPartition,
          preserveAbsence,
          ordinals,
        ) match
          case Some(parts) =>
            Columns.GroupedStrings(GroupByKey.stringsSelected(parts, width, workers))
          case None =>
            val input = Executor.interpretAt(
              child,
              selectedPartition,
              preserveAbsence,
              ordinals,
            )
            val batches = StringPairWalk.batches(input)
            Columns.GroupedStrings(GroupByKey.strings(batches, width, workers))
      case ExecutionRoute.PairArm.LongPairs =>
        val input = Executor.interpretAt(
          child,
          selectedPartition,
          preserveAbsence,
          ordinals,
        )
        Columns.GroupedLongs(
          GroupByKey.int64(RunNarrow.longPairsOf(input), width, workers),
        )

  /**
   * Int, long, and string `keys` of `groupByKey`.
   *
   * A key, value, or row filter scatters survivor ids, including a stack of one, and only the key
   * column is kept. The dense path reads the key column of the child. Neither path calls
   * [[com.ewoodbury.scarlet.columnar.GroupByKey]] or [[RunCount]], so no value list is built.
   */

  def groupKeyColumns(
      child: PhysicalOp,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Columns =
    val width = ColumnarPlanner.shuffleWidth
    val workers = ColumnarPlanner.parallelism
    FilterChain.selected(
      child,
      selectedPartition,
      preserveAbsence,
      ordinals,
    ) match
      case Some(parts) => selectedColumns(child, parts, width, workers)
      case None =>
        denseColumns(child, selectedPartition, preserveAbsence, ordinals, width, workers)

  private def selectedColumns(
      child: PhysicalOp,
      parts: Vector[Selected],
      width: Int,
      workers: Int,
  ): Columns = arm(child) match
    case ExecutionRoute.PairArm.IntPairs =>
      Columns.Ints(GroupByKeyKeys.int32Selected(parts, width, workers))
    case ExecutionRoute.PairArm.LongPairs =>
      Columns.Longs(GroupByKeyKeys.int64Selected(parts, width, workers))
    case ExecutionRoute.PairArm.StringPairs =>
      Columns.Strings(GroupByKeyKeys.stringsSelected(parts, width, workers))

  private def denseColumns(
      child: PhysicalOp,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
      width: Int,
      workers: Int,
  ): Columns =
    val input = Executor.interpretAt(
      child,
      selectedPartition,
      preserveAbsence,
      ordinals,
    )
    arm(child) match
      case ExecutionRoute.PairArm.IntPairs =>
        Columns.Ints(
          GroupByKeyKeys.int32(RunNarrow.pairsOf(input), width, workers),
        )
      case ExecutionRoute.PairArm.LongPairs =>
        Columns.Longs(
          GroupByKeyKeys.int64(RunNarrow.longPairsOf(input), width, workers),
        )
      case ExecutionRoute.PairArm.StringPairs =>
        Columns.Strings(
          GroupByKeyKeys.strings(StringPairWalk.batches(input), width, workers),
        )

  /** Pair family. A layout that is not an int, long, or string pair fails the action. */
  private def arm(child: PhysicalOp): ExecutionRoute.PairArm =
    ExecutionRoute
      .pairArm(child)
      .getOrElse(
        throw new IllegalArgumentException(
          s"groupByKey keys expects int, long, or string pairs, found ${child.shape}",
        ),
      )

  /**
   * Int `countSumByKey`.
   *
   * An owned int-pair scan, including a stack of int key and value slots and a scan with no
   * filter, is summed from those arrays. The predicates run inside the scan. The arrays are
   * aliased and not copied, and no survivor index is built. One [[Plan.MapIntKeyOp]] over that
   * source is summed the same way: the function runs once on each present survivor and is not
   * inspected, and the pair batch is not published. A null key is not passed in. Encoded morsels
   * under that one map, including a null value, observe into the same table. One
   * [[Plan.FilterKeysOp]] or [[Plan.FilterValuesOp]] directly above that map applies the slot
   * after the key function and still does not publish. A null input key is not passed to the
   * function or to a key predicate. A value predicate still sees that row. A null mapped key is
   * dropped. A null value that the slot keeps is counted and not added. A second map under the key
   * map stays on the published path. One pair [[Plan.MapOp]] whose filters are int slots, or
   * absent, is summed from that project's input morsels. The interpreter's adapter runs on every
   * row, including a null key and a null value, and is not inspected. A null projected key is
   * dropped. A null projected value is counted and not added. The pair batch is not published, and
   * [[CountSum.byKey]] is not called. One [[Plan.FilterKeysOp]] or [[Plan.FilterValuesOp]]
   * directly above that project applies the slot to the projected pair and still does not publish.
   * A key predicate is not called on a null projected key. A value predicate is not called on a
   * null projected value. A key slot that keeps a present key counts a null value and does not add
   * it. A second slot, a whole-row filter, a second map, and a long or string slot stay on the
   * published path. A whole-row step, a non-int slot, a boxed row the encoder throws on, and any
   * other pair child are interpreted, then aggregated. That path partial-aggregates survivor ids,
   * including a stack of one, and [[CountSum.byKey]] sees the published pairs. A null key is
   * dropped. A null value is counted and not added. The exchange sees dense partials of
   * `(key, count, sum)`.
   */

  def countSumColumns(
      child: PhysicalOp,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Columns =
    require(selectedPartition.isEmpty, "a partition selector cannot run an aggregate")
    val in = KeyedIn.at(child, selectedPartition, preserveAbsence, ordinals)
    import in.{batchSize, width, workers}
    child.kind match
      case PhysicalOp.Kind.Pairs =>
        val aggregated = foldedProjected(in)
          .orElse(foldedAbove(in))
          .orElse(foldedMappedAbove(in))
          .orElse(foldedMapped(in))
          .orElse(folded(child, ordinals, width, workers, batchSize)) match
          case Some(summed) => summed
          case None =>
            in.select match
              case Some(parts) => CountSum.byKeySelected(parts, width, workers, batchSize)
              case None =>
                CountSum.byKey(
                  pairsOf(
                    in.interpret,
                  ),
                  width,
                  workers,
                  batchSize,
                )
        Columns.CountSums(aggregated)
      case other =>
        throw new IllegalStateException(
          s"countSumByKey column is $other, expected int pairs",
        )

  /**
   * One pair [[Plan.MapOp]]. The input of the project is interpreted, then each morsel is summed
   * through [[IntPairProject.visitCountSums]]. `None` when a second map sits under the filters, or
   * when a step is not an int slot, including a whole-row predicate. A null key and a null value
   * are passed to the adapter. A null projected key is dropped. A null projected value is counted
   * and not added. [[CountSum.byKey]] is not called. The function is not inspected.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Any"))
  private def foldedProjected(in: KeyedIn): Option[Vector[ColumnBatch]] =
    import in.*
    child match
      case PhysicalOp.Project(under, fn) =>
        val underOp = PredicatePlan.childOf(under)
        if (KeyedPeel.pastMap(underOp)) then None
        else
          slotSteps(under, ordinals) match
            case None => None
            case Some(steps) =>
              val adapted = IntPairProject.adapt(fn)
              ownedPairs(under) match
                case Some(parts) =>
                  Some(
                    CountSum.byKeyOwnedProjected(
                      parts,
                      steps,
                      adapted,
                      width,
                      workers,
                      batchSize,
                    ),
                  )
                case None =>
                  val columns =
                    KeyedPeel.nullPairs("countSumByKey")(
                      interpretAt(under, selectedPartition, preserveAbsence, ordinals),
                    )
                  columns match
                    case Columns.Pairs(batches) =>
                      Some(
                        ProjectedPairCountSum.sum(batches, adapted, width, workers, batchSize),
                      )
                    case _ =>
                      throw new IllegalStateException(
                        "pair project count-sum expected int pairs",
                      )
      case _ => None

  /**
   * One key or value slot directly above one int-pair project. The project's input is summed, then
   * the slot sees the projected pair. `None` when a second map sits under the project, when the
   * step is not one int key or value, or when a filter under the project is not an int slot. A
   * null key and a null value are passed to the adapter. A null projected key is dropped and the
   * key predicate is not called. A null projected value is counted and not added when a key slot
   * keeps the row, and a value predicate is not called on it. [[CountSum.byKey]] is not called.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Any"))
  private def foldedAbove(in: KeyedIn): Option[Vector[ColumnBatch]] =
    import in.*
    val matched = KeyedPeel.underSlot(child).collect {
      case PhysicalOp.Project(under, fn) if KeyedPeel.intPairs(child) =>
        (under, fn)
    }
    matched.flatMap { (under, fn) =>
      if (KeyedPeel.deeperMap(under)) then None
      else
        KeyedPeel.oneIntSlot(child).flatMap { step =>
          slotSteps(under, ordinals).map { steps =>
            val adapted = IntPairProject.adapt(fn)
            ownedPairs(under) match
              case Some(parts) =>
                CountSum.byKeyOwnedAbove(
                  parts,
                  steps,
                  adapted,
                  step,
                  width,
                  workers,
                  batchSize,
                )
              case None =>
                val columns =
                  KeyedPeel.nullPairs("countSumByKey")(
                    interpretAt(under, selectedPartition, preserveAbsence, ordinals),
                  )
                columns match
                  case Columns.Pairs(batches) =>
                    ProjectedAboveCountSum.sum(batches, adapted, step, width, workers, batchSize)
                  case _ =>
                    throw new IllegalStateException(
                      "pair project count-sum expected int pairs",
                    )
          }
        }
    }

  /**
   * One key or value slot directly above one [[Plan.MapIntKeyOp]]. The map's input is summed, then
   * the slot sees the mapped key or the original value. `None` when a second map sits under the
   * key map, when the step is not one int key or value, or when a filter under the map is not an
   * int slot. A null input key is not passed to the witness or to a key predicate. A value
   * predicate still sees that row. A null mapped key is dropped. A null value that the slot keeps
   * is counted and not added. [[CountSum.byKey]] is not called. [[MapIntKey.columns]] is not
   * called.
   */
  private def foldedMappedAbove(in: KeyedIn): Option[Vector[ColumnBatch]] =
    import in.*
    val matched = KeyedPeel.underSlot(child).collect {
      case PhysicalOp.MapKey(mapped, fn) if KeyedPeel.intPairs(child) =>
        (mapped, fn)
    }
    matched.flatMap { (mapped, fn) =>
      val underOp = PredicatePlan.childOf(mapped)
      if (KeyedPeel.pastMap(underOp)) then None
      else
        KeyedPeel.oneIntSlot(child).flatMap { step =>
          slotSteps(mapped, ordinals).flatMap { steps =>
            ownedPairs(underOp) match
              case Some(parts) =>
                Some(
                  CountSum.byKeyOwnedMappedAbove(
                    parts,
                    steps,
                    fn,
                    step,
                    width,
                    workers,
                    batchSize,
                  ),
                )
              case None =>
                encoded(underOp, selectedPartition, preserveAbsence, ordinals).map { batches =>
                  CountSum.byKeyMappedAbove(
                    batches,
                    steps,
                    fn,
                    step,
                    width,
                    workers,
                    batchSize,
                  )
                }
          }
        }
    }

  /**
   * One [[Plan.MapIntKeyOp]] over an int-slot stack, or over a scan with no filter. The filters
   * stay on the source. Owned arrays alias the scan. Anything else is encoded and scanned per
   * morsel. `None` when a second map sits under the filters, or when a step is not an int slot.
   * [[CountSum.byKey]] is not called.
   */
  private def foldedMapped(in: KeyedIn): Option[Vector[ColumnBatch]] =
    import in.*
    child match
      case PhysicalOp.MapKey(mapped, fn) =>
        val underOp = PredicatePlan.childOf(mapped)
        if (KeyedPeel.pastMap(underOp)) then None
        else
          slotSteps(mapped, ordinals).flatMap { steps =>
            ownedPairs(underOp) match
              case Some(parts) =>
                Some(CountSum.byKeyOwnedMapped(parts, steps, fn, width, workers, batchSize))
              case None =>
                encoded(underOp, selectedPartition, preserveAbsence, ordinals).map { batches =>
                  CountSum.byKeyMapped(batches, steps, fn, width, workers, batchSize)
                }
          }
      case _ => None

  /**
   * Owned arrays under an int slot stack, or under a scan with no filter. `None` leaves the
   * survivor index in place. A whole-row step, a non-pair atom, and a boxed partition are `None`.
   */
  private def folded(
      child: PhysicalOp,
      ordinals: Set[Int],
      width: Int,
      workers: Int,
      batchSize: Int,
  ): Option[Vector[ColumnBatch]] =
    ownedPairs(child).flatMap { parts =>
      slotSteps(child, ordinals).map { steps =>
        CountSum.byKeyOwned(parts, steps, width, workers, batchSize)
      }
    }

  /** Fully present int pairs. Anything else, including one boxed partition, stays on encode. */
  private def ownedPairs(
      op: PhysicalOp,
  ): Option[Vector[(Array[Int], Array[Int])]] =
    val under = PredicatePlan.childOf(op)
    under match
      case PhysicalOp.Scan(PhysicalOp.Kind.Pairs, partitions) =>
        partitions.foldLeft(Option(Vector.empty[(Array[Int], Array[Int])])) { (acc, partition) =>
          (acc, partition.data) match
            case (Some(built), pairs: IntPairArrays) =>
              Some(built :+ ((pairs.keys, pairs.values)))
            case _ => None
        }
      case _ => None

  /**
   * Int key and value slots in source order. `Some(Nil)` is a scan with no filter. `None` when a
   * step is not an int slot, including a whole-row predicate.
   */
  private def slotSteps(
      child: PhysicalOp,
      ordinals: Set[Int],
  ): Option[List[Selection.Step]] =
    PredicatePlan.compile(child) match
      case None => Some(Nil)
      case Some(compiled) =>
        PredicatePlan.selectionSteps(PredicatePlan.encoded(compiled, ordinals)) match
          case Some(steps) if steps.nonEmpty && admits(steps) => Some(steps.toList)
          case _ => None

  /**
   * Source morsels under the map. A sorted batch with a null key stays on the interpreted path:
   * the pair kernel would drop a row the row path keeps.
   */
  private def encoded(
      op: PhysicalOp,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Option[Vector[ColumnBatch]] =
    try
      interpretAt(op, selectedPartition, preserveAbsence, ordinals) match
        case Columns.Pairs(batches) =>
          if (KeyedPeel.sortDropsNullKey(op, batches)) then None else Some(batches)
        case _ => None
    catch case _: NullPointerException => None

  private def admits(steps: Vector[Selection.Step]): Boolean =
    steps.forall {
      case Selection.Step.Int32(column, _) => column == 0 || column == 1
      case Selection.Step.Int64(_, _) | Selection.Step.Float64(_, _) | Selection.Step.Bool(_, _) |
          Selection.Step.Utf8(_, _) | Selection.Step.IntPair(_) | Selection.Step.LongPair(_) |
          Selection.Step.StringPair(_) | Selection.Step.IntTriple(_, _) =>
        false
    }

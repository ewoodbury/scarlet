package com.ewoodbury.scarlet.execution

import scala.annotation.tailrec

import com.ewoodbury.scarlet.api.internal.{DictionaryStringPredicate, IntJoinTriplePredicate}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*
import com.ewoodbury.scarlet.execution.FunctionWitness
import com.ewoodbury.scarlet.execution.PlanInfo.Operator
import com.ewoodbury.scarlet.execution.schema.*

/**
 * The planner for scans and narrow ops: source classification, element chains, pair slot filters
 * and value maps. Each narrow node asks [[PlanInfo]] for its kernel here; the project, filter, map
 * value, and int-to-long map value binders are folded in.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Any",
    "org.wartremover.warts.Throw",
    "org.wartremover.warts.Null",
  ),
)
private[execution] object PlanNarrow:

  enum ElementStep:
    case Filter(predicate: AnyRef)
    case Project(mapper: AnyRef)

  /**
   * The scan case of [[PhysicalPlanner]]. Slot filters and pair maps are plan-level arms there,
   * built through this module's entries.
   */
  def lower(plan: Plan[?]): Option[PhysicalOp] =
    plan match
      case source: Plan.Source[_] =>
        classify(source).map(kind => PhysicalOp.Scan(kind, source.partitions))
      case _ => None

  def classify(source: Plan.Source[?]): Option[PhysicalOp.Kind] =
    source.partitions match
      case _: StreamedPartitions => Some(PhysicalOp.Kind.Columns)
      case _ =>
        source.descriptor match
          case Plan.SourceDescriptor.Columns => classifyColumns(source)
          case Plan.SourceDescriptor.Unknown => classifyData(source.partitions)
          case descriptor =>
            val inferred = classifyData(source.partitions)
            classifyDescribed(source, descriptor, inferred)

  private def classifyDescribed(
      source: Plan.Source[?],
      descriptor: Plan.SourceDescriptor,
      inferred: Option[PhysicalOp.Kind],
  ): Option[PhysicalOp.Kind] =
    descriptor match
      case Plan.SourceDescriptor.Columns | Plan.SourceDescriptor.Unknown => None
      case _ =>
        val describedKind = kindOf(descriptor)
        inferred match
          case Some(kind)
              if describedKind.contains(kind) && dataMatchesDescriptor(source, descriptor) =>
            Some(kind)
          case None if source.partitions.forall(_.data.isEmpty) => describedKind
          case _ =>
            LoweringTrace.note(source, "ScanLowering")
            None

  private def classifyColumns(source: Plan.Source[?]): Option[PhysicalOp.Kind] =
    source.partitions match
      case _: StreamedPartitions => Some(PhysicalOp.Kind.Columns)
      case _ =>
        val tables = source.partitions.map(_.data).collect { case columns: WideColumns => columns }
        if (tables.size != source.partitions.size) then
          LoweringTrace.note(source, "ScanLowering")
          None
        else
          val agreed = tables.headOption match
            case Some(head) => tables.forall(table => Schema.same(table.fields, head.fields))
            case None => false
          if (agreed) then Some(PhysicalOp.Kind.Columns)
          else
            LoweringTrace.note(source, "ScanLowering")
            None

  private def kindOf(descriptor: Plan.SourceDescriptor): Option[PhysicalOp.Kind] = descriptor match
    // Boundary guard: classify returns on Unknown before this match.
    case Plan.SourceDescriptor.Unknown => None
    case Plan.SourceDescriptor.Ints => Some(PhysicalOp.Kind.Ints)
    case Plan.SourceDescriptor.Longs => Some(PhysicalOp.Kind.Longs)
    case Plan.SourceDescriptor.Doubles => Some(PhysicalOp.Kind.Floats)
    case Plan.SourceDescriptor.Pairs => Some(PhysicalOp.Kind.Pairs)
    case Plan.SourceDescriptor.Strings => Some(PhysicalOp.Kind.Strings)
    case Plan.SourceDescriptor.Bools => Some(PhysicalOp.Kind.Bools)
    case Plan.SourceDescriptor.LongPairs => Some(PhysicalOp.Kind.LongPairs)
    case Plan.SourceDescriptor.Float32s => Some(PhysicalOp.Kind.Float32s)
    case Plan.SourceDescriptor.Columns => Some(PhysicalOp.Kind.Columns)

  private def dataMatchesDescriptor(
      source: Plan.Source[?],
      descriptor: Plan.SourceDescriptor,
  ): Boolean =
    val owned = ownedClass(descriptor)
    if (owned.exists(cls => source.partitions.forall(partition => cls.isInstance(partition.data))))
    then true
    else
      val rows = source.partitions.iterator.flatMap(_.data.iterator)
      val matches: Any => Boolean = descriptor match
        case Plan.SourceDescriptor.Ints => _.isInstanceOf[Int]
        case Plan.SourceDescriptor.Longs => _.isInstanceOf[Long]
        case Plan.SourceDescriptor.Doubles => _.isInstanceOf[Double]
        case Plan.SourceDescriptor.Pairs => isIntPairValue
        case Plan.SourceDescriptor.Strings => isStringValue
        case Plan.SourceDescriptor.Bools => _.isInstanceOf[Boolean]
        case Plan.SourceDescriptor.LongPairs => isLongPairValue
        case Plan.SourceDescriptor.Float32s => _.isInstanceOf[Float]
        case Plan.SourceDescriptor.Columns | Plan.SourceDescriptor.Unknown => _ => false
      rows.forall(matches)

  private def ownedClass(descriptor: Plan.SourceDescriptor): Option[Class[?]] =
    import com.ewoodbury.scarlet.core.internal.{
      BoolArrays,
      DoubleArrays,
      FloatArrays,
      IntArrays,
      IntPairArrays,
      LongArrays,
      LongPairArrays,
      StringArrays,
    }
    descriptor match
      case Plan.SourceDescriptor.Ints => Some(classOf[IntArrays])
      case Plan.SourceDescriptor.Longs => Some(classOf[LongArrays])
      case Plan.SourceDescriptor.Doubles => Some(classOf[DoubleArrays])
      case Plan.SourceDescriptor.Pairs => Some(classOf[IntPairArrays])
      case Plan.SourceDescriptor.Bools => Some(classOf[BoolArrays])
      case Plan.SourceDescriptor.Strings => Some(classOf[StringArrays])
      case Plan.SourceDescriptor.LongPairs => Some(classOf[LongPairArrays])
      case Plan.SourceDescriptor.Float32s => Some(classOf[FloatArrays])
      case Plan.SourceDescriptor.Columns => Some(classOf[WideColumns])
      case Plan.SourceDescriptor.Unknown => None

  private def isIntPairValue(value: Any): Boolean = value match
    case (_: Int, _: Int) => true
    case _ => false

  private def isLongPairValue(value: Any): Boolean = value match
    case (_: Long, _: Long) => true
    case _ => false

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def isStringValue(value: Any): Boolean = value match
    case null => true
    case _: String => true
    case _ => false

  private def classifyData(partitions: Seq[Partition[?]]): Option[PhysicalOp.Kind] =
    if (partitions.isEmpty) then None
    else
      val values = partitions.iterator.flatMap(_.data.iterator)
      values.nextOption().flatMap(value => classifyValue(value, values))

  /**
   * The first present value selects the kind. A leading empty cell can only witness a string. A
   * pair witness is two `Int` cells or two `Long` cells. A `(String, Int)` cell witnesses string
   * pairs, including a null int. A leading null key keeps looking until a present string key. A
   * leading null component does not witness [[PhysicalOp.Kind.Pairs]] or
   * [[PhysicalOp.Kind.LongPairs]]. A later null on a witnessed boxed int pair stays absent.
   * Grouped sum also accepts a leading null; see [[PhysicalPlanner.groupedPairSource]].
   */
  private def classifyValue(value: Any, rest: Iterator[Any]): Option[PhysicalOp.Kind] =
    Option(value) match
      case Some(_: Int) => Some(PhysicalOp.Kind.Ints)
      case Some(_: Long) => Some(PhysicalOp.Kind.Longs)
      case Some(_: Double) => Some(PhysicalOp.Kind.Floats)
      case Some(_: Float) => Some(PhysicalOp.Kind.Float32s)
      case Some((_: Int, _: Int)) => Some(PhysicalOp.Kind.Pairs)
      case Some((_: Long, _: Long)) => Some(PhysicalOp.Kind.LongPairs)
      case Some(value) if StringPairPlan.presentKey(value) => StringPairPlan.confirm(rest)
      case Some(value) if StringPairPlan.nullKey(value) => StringPairPlan.witness(rest)
      case Some(_: Boolean) => Some(PhysicalOp.Kind.Bools)
      case Some(_: String) => Some(PhysicalOp.Kind.Strings)
      case Some(_) => None
      case None => stringWitness(rest)

  @tailrec
  private def stringWitness(values: Iterator[Any]): Option[PhysicalOp.Kind] =
    values.nextOption() match
      case None => None
      case Some(value) =>
        Option(value) match
          case None => stringWitness(values)
          case Some(_: String) => Some(PhysicalOp.Kind.Strings)
          case Some(_) => None

  def elementSteps(
      plan: Plan[?],
      limit: Int,
  ): (Plan[?], List[ElementStep]) =
    @tailrec
    def collect(
        current: Plan[?],
        remaining: Int,
        steps: List[ElementStep],
    ): (Plan[?], List[ElementStep]) =
      if (remaining == 0) then (current, steps)
      else
        current match
          case Plan.FilterOp(source, predicate) =>
            collect(source, remaining - 1, ElementStep.Filter(predicate) :: steps)
          case Plan.MapOp(source, mapper) =>
            collect(source, remaining - 1, ElementStep.Project(mapper) :: steps)
          case _ => (current, steps)

    collect(plan, limit, Nil)

  /**
   * The plan under the outer `count` element steps of `plan`.
   *
   * A rel chain is one node, not `count` map and filter nodes. The steps live on the physical
   * pipeline, and the source the chain was built over is the scan those steps read.
   */
  def below(plan: Plan[?], count: Int): Plan[?] = plan match
    case Plan.RelOp(_, sources, _) if count > 0 =>
      sources.headOption.getOrElse(elementSteps(plan, count)._1)
    case other => elementSteps(other, count)._1

  /**
   * One [[PhysicalOp.Pipeline]] per element chain, for a caller that carries the steps in a
   * [[com.ewoodbury.scarlet.core.internal.Rel]] instead of a plan.
   *
   * A rel chain states one node per step, so appending cannot nest: a step over an existing
   * pipeline joins it, exactly as [[lowerElementSteps]] folds a stack of plan steps into one op. A
   * pair chain keeps the plan path. Bools, float32, and the element kinds go to
   * [[lowerElementSteps]], which keeps one filter as [[PhysicalOp.Filter]].
   */
  def elementChain(
      child: PhysicalOp,
      steps: List[ElementStep],
  ): Option[PhysicalOp] = child match
    case PhysicalOp.Pipeline(base, existing) => Some(PhysicalOp.Pipeline(base, existing ++ steps))
    case _ =>
      child.kind match
        case PhysicalOp.Kind.Ints | PhysicalOp.Kind.Longs | PhysicalOp.Kind.Floats |
            PhysicalOp.Kind.Float32s | PhysicalOp.Kind.Strings | PhysicalOp.Kind.Bools =>
          lowerElementSteps(child, steps)
        case _ => None

  def lowerElementSteps(
      child: PhysicalOp,
      steps: List[ElementStep],
  ): Option[PhysicalOp] = child.kind match
    case PhysicalOp.Kind.Bools =>
      if (elementFilters(child, steps)) then BoolPipeline.lower(child, steps) else None
    case PhysicalOp.Kind.Ints | PhysicalOp.Kind.Longs | PhysicalOp.Kind.Floats |
        PhysicalOp.Kind.Strings =>
      // The kind names this element chain. [[ProjectBinding]] asks for [[KernelChoice.Project]]
      // or [[KernelChoice.Pipeline]]. This match does not pick the class.
      chain(child, steps)
    case PhysicalOp.Kind.Float32s =>
      float32Steps(child, steps)
    case PhysicalOp.Kind.Pairs | PhysicalOp.Kind.Triples | PhysicalOp.Kind.LongPairs =>
      steps.foldLeft(Option(child)) { (current, step) =>
        current.flatMap(op => lowerElementStep(op, step))
      }
    case PhysicalOp.Kind.StringPairs =>
      steps.foldLeft(Option(child)) { (current, step) =>
        current.flatMap(op => lowerStringRow(op, step))
      }
    case PhysicalOp.Kind.LongCounts | PhysicalOp.Kind.LongTriples | PhysicalOp.Kind.StringTriples |
        PhysicalOp.Kind.GroupedInts | PhysicalOp.Kind.GroupedStrings |
        PhysicalOp.Kind.GroupedLongs | PhysicalOp.Kind.LongOuter | PhysicalOp.Kind.StringOuter |
        PhysicalOp.Kind.CountSums | PhysicalOp.Kind.LongCountSums |
        PhysicalOp.Kind.StringCountSums | PhysicalOp.Kind.GroupedIntLongs |
        PhysicalOp.Kind.IntLongTriples | PhysicalOp.Kind.IntLongOuter | PhysicalOp.Kind.Columns =>
      None

  /**
   * A whole-row string filter, or one `(String, Int) => (String, Int)` project. A whole-row filter
   * above a string-pair project stays on the row path. A project above a slot filter on that
   * project stays there too. [[PlanSort.lowerString]] admits one such project under the sort.
   */
  private def lowerStringRow(child: PhysicalOp, step: ElementStep): Option[PhysicalOp] =
    step match
      case ElementStep.Filter(_) if StringPairSlot.containsProject(child) => None
      case ElementStep.Filter(predicate) =>
        fixedFilter(child, PhysicalOp.Slot.Row, predicate)
      case ElementStep.Project(mapper)
          if returnsIntPair(mapper) && !StringPairSlot.filterCoversProject(child) =>
        Some(PhysicalOp.Project(child, mapper))
      case ElementStep.Project(_) => None

  private def lowerElementStep(child: PhysicalOp, step: ElementStep): Option[PhysicalOp] =
    // A whole-row filter or a project above a key map sees a null key the row path unboxes.
    if (MapIntKey.inTree(child)) then None
    else
      step match
        // A whole-row filter above a long-pair project stays on the row path. A filter over a
        // scan, or over a long-pair filter stack that has no project, still lowers.
        case ElementStep.Filter(_) if LongPairSlot.containsProject(child) => None
        case ElementStep.Filter(predicate) =>
          rowFilter(child, predicate)
        case ElementStep.Project(_) if IntLongParents.widened(child) => None
        case ElementStep.Project(mapper) =>
          child.kind match
            case PhysicalOp.Kind.Triples if child.isInnerTriple =>
              Some(PhysicalOp.Project(child, mapper))
            case PhysicalOp.Kind.Pairs if returnsIntPair(mapper) =>
              Some(PhysicalOp.Project(child, mapper))
            case PhysicalOp.Kind.LongPairs if returnsIntPair(mapper) =>
              Some(PhysicalOp.Project(child, mapper))
            case _ => None

  private val MaxDictionaryStringLiterals = 8

  def dictionaryStringLiterals(predicate: Any): Option[Vector[String]] =
    predicate match
      case recognized: DictionaryStringPredicate[?] =>
        val literals = recognized.literals
        Option.when(
          literals.nonEmpty &&
            literals.length <= MaxDictionaryStringLiterals &&
            literals.forall(presentLiteral),
        )(literals)
      case _ => None

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def presentLiteral(value: String): Boolean = value match
    case null => false
    case _ => true

  private def mapsValue(fn: Any): Boolean =
    FunctionWitness.declaredElement(PhysicalOp.Kind.Ints, fn) ||
      FunctionWitness.declaredElement(PhysicalOp.Kind.Longs, fn) ||
      FunctionWitness.declaredIntToLong(fn)

  /**
   * An int map over an int or string pair, a long map over a long pair or a widened int-long
   * project, and an int-to-long map over an int pair. The kind check runs before the ask, so a
   * refused kind leaves [[PlanInfo.chooseCallsForTest]] at zero. [[MapIntKey.inTree]] refuses
   * first.
   */
  private def mapValues(child: PhysicalOp, fn: AnyRef): Option[PhysicalOp] =
    if (MapIntKey.inTree(child)) then None
    else if (FunctionWitness.declaredElement(PhysicalOp.Kind.Ints, fn)) then
      child.kind match
        case PhysicalOp.Kind.Pairs | PhysicalOp.Kind.StringPairs => mapValue(child, fn)
        case _ => None
    else if (FunctionWitness.declaredElement(PhysicalOp.Kind.Longs, fn)) then
      child.kind match
        case PhysicalOp.Kind.LongPairs => mapValue(child, fn)
        case _ => Option.when(IntLongParents.widened(child))(PhysicalOp.MapValue(child, fn))
    else
      child.kind match
        case PhysicalOp.Kind.Pairs => intLongMapValue(child, fn)
        case _ => None

  def mapValue(child: PhysicalOp, fn: AnyRef): Option[PhysicalOp] =
    asked(child, Operator.MapValues, KernelChoice.MapValue)(PhysicalOp.MapValue(child, fn))

  def intLongMapValue(child: PhysicalOp, fn: AnyRef): Option[PhysicalOp] =
    asked(child, Operator.IntLongMapValue, KernelChoice.IntLongMapValue)(
      PhysicalOp.IntLongMapValue(child, fn),
    )

  private def returnsIntPair(function: Any): Boolean =
    FunctionWitness.declaredElement(PhysicalOp.Kind.Pairs, function)

  /**
   * The plan-level entry for a `mapIntKey` key map. A second key map above a slot filter would
   * publish the filtered key. Two maps with no filter between them still lower. An int-to-long
   * value is not an int pair.
   */
  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private[execution] def mapIntKeyPlan(
      source: Plan[?],
      lowerChild: Plan[?] => Option[PhysicalOp],
      fn: AnyRef,
  ): Option[PhysicalOp] =
    // Named erasure boundary: the builder stores an `Int => Int` in an `Expr.Opaque`, whose fn
    // field is AnyRef. The rel form only exists for that witness, so the cast cannot fail.
    lowerChild(source).flatMap { child =>
      if (MapIntKey.filtered(child) || IntLongParents.widened(child)) then None
      else
        child.kind match
          case PhysicalOp.Kind.Pairs =>
            Some(PhysicalOp.MapKey(child, fn.asInstanceOf[Int => Int]))
          case _ => None
    }

  /**
   * The plan-level entry for a `mapValues` slot map. The witness guard runs before the lower, so a
   * refused function leaves [[PlanInfo.chooseCallsForTest]] at zero.
   */
  private[execution] def mapValuesPlan(
      source: Plan[?],
      lowerChild: Plan[?] => Option[PhysicalOp],
      fn: AnyRef,
  ): Option[PhysicalOp] =
    if mapsValue(fn) then lowerChild(source).flatMap(mapValues(_, fn))
    else None

  /** A one-slot filter above a key map or a single project stays; other projects refuse. */
  private[execution] def slotFilter(
      child: PhysicalOp,
      pick: ColumnPick,
      predicate: AnyRef,
  ): Option[PhysicalOp] =
    columnFilter(
      child,
      pick match
        case ColumnPick.Key => PhysicalOp.Slot.Key
        case ColumnPick.Value => PhysicalOp.Slot.Value,
      predicate,
    )

  private def columnFilter(
      child: PhysicalOp,
      slot: PhysicalOp.Slot,
      predicate: AnyRef,
  ): Option[PhysicalOp] =
    if (
        MapIntKey.slotAbove(child, slot) || StringPairSlot.oneProject(child) ||
        LongPairSlot.oneProject(child)
      )
    then Some(PhysicalOp.Filter(child, slot, predicate))
    else if (
        MapIntKey.inTree(child) || LongPairSlot.containsProject(child) ||
        StringPairSlot.containsProject(child)
      )
    then None
    else slotFilter(child, slot, predicate)

  /**
   * One float32 filter or one `Float => Float` map; two or more steps stay on rows. A float32
   * child is not an element kind of [[chain]], so this never enters the double pipeline.
   */
  private def float32Steps(child: PhysicalOp, steps: List[ElementStep]): Option[PhysicalOp] =
    steps match
      case List(ElementStep.Filter(predicate)) =>
        fixedFilter(child, PhysicalOp.Slot.Element, predicate)
      case List(ElementStep.Project(mapper))
          if FunctionWitness.declaredElement(child.kind, mapper) =>
        project(child, mapper)
      case _ => None

  private def asked(child: PhysicalOp, operator: Operator, tag: KernelChoice)(
      built: => PhysicalOp,
  ): Option[PhysicalOp] =
    Option.when(PlanInfo.asked(child, operator).contains(tag))(built)

  /**
   * An int, long, double, or string element chain whose maps are declared for the kind. A chain
   * with a filter asks [[KernelChoice.Filter]]; each multi-step run asks
   * [[KernelChoice.Pipeline]], including a run that is only filters. A dictionary string filter
   * splits a run.
   */
  def chain(child: PhysicalOp, steps: List[ElementStep]): Option[PhysicalOp] =
    val elementKind = child.kind match
      case PhysicalOp.Kind.Ints | PhysicalOp.Kind.Longs | PhysicalOp.Kind.Floats |
          PhysicalOp.Kind.Strings =>
        true
      case _ => false
    def declared = steps.forall {
      case ElementStep.Filter(_) => true
      case ElementStep.Project(mapper) => FunctionWitness.declaredElement(child.kind, mapper)
    }
    if (!elementKind || !declared || !elementFilters(child, steps)) then None
    else assemble(child, steps)

  def project(child: PhysicalOp, fn: AnyRef): Option[PhysicalOp] =
    asked(child, Operator.Project, KernelChoice.Project)(PhysicalOp.Project(child, fn))

  def pipeline(child: PhysicalOp, steps: List[ElementStep]): Option[PhysicalOp] =
    asked(child, Operator.Pipeline, KernelChoice.Pipeline)(PhysicalOp.Pipeline(child, steps))

  private def assemble(child: PhysicalOp, steps: List[ElementStep]): Option[PhysicalOp] =
    def lower(current: PhysicalOp, remaining: List[ElementStep]): Option[PhysicalOp] =
      val (ordinary, rest) = remaining.span {
        case ElementStep.Filter(predicate) =>
          child.kind match
            case PhysicalOp.Kind.Strings => dictionaryStringLiterals(predicate).isEmpty
            case _ => true
        case ElementStep.Project(_) => true
      }
      val chunked = ordinary match
        case Nil => Some(current)
        case List(ElementStep.Filter(predicate)) =>
          Some(PhysicalOp.Filter(current, PhysicalOp.Slot.Element, predicate))
        case run => pipeline(current, run)
      chunked.flatMap { built =>
        rest match
          case ElementStep.Filter(predicate) :: tail =>
            lower(PhysicalOp.Filter(built, PhysicalOp.Slot.Element, predicate), tail)
          case Nil => Some(built)
          case _ =>
            throw new IllegalStateException("only a dictionary string filter splits a pipeline")
      }
    lower(child, steps)

  /**
   * A key or value filter. A filter above an int-long project or a widened int-long parent stays
   * without asking; every other child asks [[KernelChoice.Filter]] for the slot's operator.
   */
  def slotFilter(
      child: PhysicalOp,
      which: PhysicalOp.Slot,
      predicate: AnyRef,
  ): Option[PhysicalOp] =
    if (KindTable.isIntLongProject(child) || IntLongParents.widened(child)) then
      Some(PhysicalOp.Filter(child, which, predicate))
    else
      val operator = which match
        case PhysicalOp.Slot.Key => Operator.FilterKeys
        case PhysicalOp.Slot.Value => Operator.FilterValues
        case _ => Operator.Filter
      filterAsked(child, operator, Some(which), predicate)

  /** A whole-row filter: pair rows, a recognized triple slot, or an inner triple row. */
  def rowFilter(child: PhysicalOp, predicate: AnyRef): Option[PhysicalOp] =
    if (IntLongParents.widened(child)) then
      Some(PhysicalOp.Filter(child, PhysicalOp.Slot.Row, predicate))
    else filterAsked(child, Operator.Filter, rowSlot(child, predicate), predicate)

  def fixedFilter(
      child: PhysicalOp,
      which: PhysicalOp.Slot,
      predicate: AnyRef,
  ): Option[PhysicalOp] =
    filterAsked(child, Operator.Filter, Some(which), predicate)

  /** True when a chain has no filter, or the child admits a filter. */
  def elementFilters(child: PhysicalOp, steps: List[ElementStep]): Boolean =
    val filters = steps.exists {
      case ElementStep.Filter(_) => true
      case ElementStep.Project(_) => false
    }
    !filters || PlanInfo.asked(child, Operator.Filter).contains(KernelChoice.Filter)

  private def filterAsked(
      child: PhysicalOp,
      operator: Operator,
      which: Option[PhysicalOp.Slot],
      predicate: AnyRef,
  ): Option[PhysicalOp] =
    which.flatMap(chosen =>
      asked(child, operator, KernelChoice.Filter)(PhysicalOp.Filter(child, chosen, predicate)),
    )

  private def rowSlot(child: PhysicalOp, predicate: Any): Option[PhysicalOp.Slot] =
    child.kind match
      case PhysicalOp.Kind.Pairs | PhysicalOp.Kind.LongPairs => Some(PhysicalOp.Slot.Row)
      case PhysicalOp.Kind.Triples =>
        val recognized = predicate match
          case triple: IntJoinTriplePredicate[?] =>
            Some(triple.selectedSlot match
              case IntJoinTriplePredicate.Slot.Key => PhysicalOp.Slot.TripleKey
              case IntJoinTriplePredicate.Slot.LeftValue => PhysicalOp.Slot.TripleLeftValue
              case IntJoinTriplePredicate.Slot.RightValue => PhysicalOp.Slot.TripleRightValue)
          case _ => None
        recognized.orElse(Option.when(child.isInnerTriple)(PhysicalOp.Slot.TripleRow))
      case _ => None

  // Binder table rows for this family, asked through [[PlanInfo.choose]].
  /** `filter`, `filterKeys`, and `filterValues`. Each one builds [[KernelChoice.Filter]]. */
  private[execution] def filterParent(operator: Operator): Boolean = operator match
    case Operator.Filter | Operator.FilterKeys | Operator.FilterValues => true
    case Operator.CountByKey | Operator.ReduceByKey | Operator.CountSumByKey | Operator.MapValues |
        Operator.IntLongMapValue | Operator.TupleMap | Operator.SortByIntKey |
        Operator.SortByIntValueDesc | Operator.SortByLongKey | Operator.SortByStringKey |
        Operator.SortByLongValueDesc | Operator.SortByStringValueDesc | Operator.GroupByKey |
        Operator.Distinct | Operator.Keys | Operator.Values | Operator.Project |
        Operator.Pipeline | Operator.Union =>
      false

  /**
   * Layouts a filter already runs: int, long, and string pairs, one int, long, double, string, or
   * boolean column, and three int columns for a whole-row filter only. `filterKeys` and
   * `filterValues` on three int columns are [[scala.None]], so an unprojected join does not grow a
   * key or value slot. A whole-row filter is not declined for [[NullPolicy.Absence]]: an outer int
   * join already lowers one named column, and that kernel fails closed. Those two slot parents
   * still refuse that column. [[KindTable.AssumedIntLong]] does not reach this match.
   */
  private[execution] def filterChoice(
      layout: Vector[ColumnLayout],
      operator: Operator,
  ): Option[KernelChoice] =
    if (filterLayout(layout.map(_.columnType), operator)) then Some(KernelChoice.Filter) else None

  private[execution] def filterLayout(types: Vector[ColumnType], operator: Operator): Boolean =
    types match
      case Vector(ColumnType.Int32, ColumnType.Int32) => true
      case Vector(ColumnType.Int64, ColumnType.Int64) => true
      case Vector(ColumnType.Utf8Dict, ColumnType.Int32) => true
      case Vector(ColumnType.Int32, ColumnType.Int32, ColumnType.Int32) => wholeRow(operator)
      case Vector(ColumnType.Int32) => true
      case Vector(ColumnType.Int64) => true
      case Vector(ColumnType.Float64) => true
      case Vector(ColumnType.Float32) => true
      case Vector(ColumnType.Utf8Dict) => true
      case Vector(ColumnType.Bool) => true
      case _ => false

  /** A whole-row filter. A key or value slot on three int columns is not this parent. */
  private[execution] def wholeRow(operator: Operator): Boolean = operator match
    case Operator.Filter => true
    case _ => false

  /**
   * A same-type element map. [[Operator.Project]] is one step. [[Operator.Pipeline]] is a group.
   */
  private[execution] def projectParent(operator: Operator): Boolean = operator match
    case Operator.Project | Operator.Pipeline => true
    case _ => false

  /**
   * One int, long, double, or string column. A boolean column stays [[scala.None]]: there is no
   * specialized boolean apply. A pair and three int columns are not this map.
   * [[KindTable.AssumedIntLong]] does not reach this match.
   */
  private[execution] def projectChoice(
      layout: Vector[ColumnLayout],
      operator: Operator,
  ): Option[KernelChoice] =
    if (projectLayout(layout.map(_.columnType))) then projectTag(operator) else None

  private[execution] def projectLayout(types: Vector[ColumnType]): Boolean = types match
    case Vector(ColumnType.Int32) => true
    case Vector(ColumnType.Int64) => true
    case Vector(ColumnType.Float64) => true
    case Vector(ColumnType.Float32) => true
    case Vector(ColumnType.Utf8Dict) => true
    case _ => false

  private[execution] def projectTag(operator: Operator): Option[KernelChoice] = operator match
    case Operator.Project => Some(KernelChoice.Project)
    case Operator.Pipeline => Some(KernelChoice.Pipeline)
    case _ => None

  /**
   * Same-type and int-to-long `mapValues` on a pair. First match over disjoint `(types, operator)`
   * pairs; any other pair is [[scala.None]].
   */
  private[execution] def pairNarrow(
      types: Vector[ColumnType],
      operator: Operator,
  ): Option[KernelChoice] =
    (types, operator) match
      case (Vector(ColumnType.Int32, ColumnType.Int32), Operator.MapValues) =>
        Some(KernelChoice.MapValue)
      case (Vector(ColumnType.Int64, ColumnType.Int64), Operator.MapValues) =>
        Some(KernelChoice.MapValue)
      case (Vector(ColumnType.Utf8Dict, ColumnType.Int32), Operator.MapValues) =>
        Some(KernelChoice.MapValue)
      case (Vector(ColumnType.Int32, ColumnType.Int32), Operator.IntLongMapValue) =>
        Some(KernelChoice.IntLongMapValue)
      case _ =>
        None

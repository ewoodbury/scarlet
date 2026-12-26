package com.ewoodbury.scarlet.execution

import scala.annotation.tailrec

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/** Classifies a plan source into the physical kind its data witnesses. */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Any",
    "org.wartremover.warts.Throw",
    "org.wartremover.warts.Null",
  ),
)
private[execution] object PlanNarrowClassify:

  private[execution] def classify(source: Plan.Source[?]): Option[PhysicalOp.Kind] =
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

package com.ewoodbury.scarlet.core.internal

import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

/**
 * Schema already stored on a wide plan, when every partition agrees.
 *
 * Used to reject an expression before a job starts. A plan whose schema is not on the source
 * returns [[None]], and execution checks again.
 */
private[scarlet] object WideFields:

  /** Identity key with a weak reference, for [[schemas]]. */
  final class NodeKey(node: Rel) extends java.lang.ref.WeakReference[Rel](node):
    private val hash = System.identityHashCode(node)
    override def hashCode: Int = hash
    override def equals(other: Any): Boolean = other match
      case key: NodeKey =>
        val mine = get
        mine != null && (mine eq key.get)
      case _ => false

  def known(plan: Plan[?]): Option[Vector[ColumnField]] = plan match
    case Plan.TableScan(source) => Some(source.schema)
    case Plan.Source(partitions: StreamedPartitions, _) =>
      Some(partitions.schema)
    case Plan.Source(partitions, _) =>
      val tables = partitions.flatMap(_.data match
        case columns: WideColumns => Some(columns.fields)
        case _ => None)
      tables match
        case first +: rest
            if tables.size == partitions.size && rest
              .forall(fields => Schema.same(fields, first)) =>
          Some(first)
        case _ =>
          None
    case Plan.RelOp(Rel.Window(Rel.ElemScan(_), _, _, calls, _), Vector(source)) =>
      known(source).map(fields => fields ++ calls.map(call => WindowFn.fieldOf(call, fields)))
    case Plan.RelOp(Rel.Distinct(Rel.ElemScan(_)), Vector(source)) => known(source)
    // A typed union stores the kindless node over two element placeholders; the plan-level walk
    // reads the child plans, the way the kinded arm it replaces did. A wide SQL union keeps wide
    // rel inputs and falls through to knownRel.
    case Plan.RelOp(Rel.Union(Rel.ElemScan(_), Rel.ElemScan(_)), Vector(left, right)) =>
      sameFields(left, right)
    // A typed set op stores the kindless node over two element placeholders; the plan-level walk
    // reads the child plans, the way the kinded arm it replaces did. The wide branch keeps wide
    // rel inputs and falls through to knownRel.
    case Plan.RelOp(
          Rel.Intersect(Rel.ElemScan(_), Rel.ElemScan(_), _) |
          Rel.Except(Rel.ElemScan(_), Rel.ElemScan(_), _),
          Vector(left, right),
        ) =>
      sameFields(left, right)
    case Plan.RelOp(rel, _) => knownRel(rel)
    case _ =>
      None

  /**
   * Schemas already derived, by node identity. A chain of projections otherwise re-derives the
   * schema of the whole chain at every step, which made binding many computed columns quadratic
   * (ClickBench Q29, TPC-H Q19). Nodes are immutable, so a derived schema stays valid. Keys are
   * weak, so a finished plan's nodes are collected normally. Only known schemas are stored: an
   * unknown one can become known once sources are attached.
   */
  private val schemas =
    new java.util.concurrent.ConcurrentHashMap[
      WideFields.NodeKey,
      Vector[ColumnField],
    ]

  private val derived = new java.util.concurrent.atomic.AtomicLong

  /** How many node schemas were derived rather than read back. Used by tests. */
  private[scarlet] def derivedSchemasForTest: Long = derived.get

  private val CacheLimit = 16384

  /** Records a schema already validated by the caller so [[knownRel]] does not re-derive it. */
  private[scarlet] def remember(rel: Rel, fields: Vector[ColumnField]): Unit =
    if schemas.size > CacheLimit then schemas.clear()
    val _ = schemas.put(new NodeKey(rel), fields)

  def knownRel(rel: Rel): Option[Vector[ColumnField]] =
    val key = new NodeKey(rel)
    val held = schemas.get(key)
    if held != null then Some(held)
    else
      val found = deriveRel(rel)
      found.foreach(fields => schemas.put(key, fields))
      if schemas.size > CacheLimit then schemas.clear()
      found

  private def deriveRel(rel: Rel): Option[Vector[ColumnField]] =
    val _ = derived.incrementAndGet()
    rel match
      case Rel.Scan(schema, _) if schema.fields.nonEmpty => Some(schema.fields)
      case Rel.Scan(_, _) => None
      // An element chain reads one element, not a wide row, so it has no wide fields.
      case Rel.ElemScan(_) => None
      case Rel.FilterOpaque(input, _, _) => knownRel(input)
      case Rel.Filter(input, _, _) => knownRel(input)
      case Rel.Project(_, _, Some(_)) => None
      case Rel.Project(input, spec, None) =>
        knownRel(input).flatMap(Expr.fields(_, spec))
      case Rel.Join(left, right, _, rightKey, _, _, JoinPlace.Wide, _) =>
        joinedRel(knownRel(left), knownRel(right), rightKey.ordinal)
      case _: Rel.Join => None
      case Rel.Aggregate(_, _, _, Some(_)) => None
      case Rel.Aggregate(input, keys, measures, None) =>
        knownRel(input).flatMap(fields => GroupShape.output(fields, keys, measures))
      case Rel.Sort(_, _, Some(_)) => None
      case Rel.Sort(input, _, None) => knownRel(input)
      case Rel.Limit(input, _, _) => knownRel(input)
      case Rel.Distinct(input) => knownRel(input)
      case Rel.Union(left, right) => sameRel(left, right)
      case Rel.Intersect(left, right, _) => sameRel(left, right)
      case Rel.Except(left, right, _) => sameRel(left, right)
      case Rel.Window(input, _, _, calls, _) =>
        knownRel(input).map(fields => fields ++ calls.map(call => WindowFn.fieldOf(call, fields)))
      case Rel.Unnest(input, column, keep, _) =>
        knownRel(input).flatMap(unnested(_, column, keep))

  /** The kept columns and the element, or `None` when `column` is not a list. */
  def unnested(
      fields: Vector[ColumnField],
      column: Int,
      keep: Vector[Int],
  ): Option[Vector[ColumnField]] =
    fields.lift(column).map(_.kind) match
      case Some(ColumnKind.List(element)) if keep.forall(fields.isDefinedAt) =>
        Some(keep.flatMap(fields.lift(_)) :+ ColumnField(UnnestName, element))
      case _ => None

  /** What the element is called when the query does not name it. */
  val UnnestName: String = "unnest"

  private def sameRel(left: Rel, right: Rel): Option[Vector[ColumnField]] =
    (knownRel(left), knownRel(right)) match
      case (Some(leftFields), Some(rightFields)) if Schema.same(leftFields, rightFields) =>
        Some(leftFields)
      case _ => None

  private def joinedRel(
      left: Option[Vector[ColumnField]],
      right: Option[Vector[ColumnField]],
      rightKey: Int,
  ): Option[Vector[ColumnField]] = (left, right) match
    case (Some(leftFields), Some(rightFields)) if rightKey >= 0 && rightKey < rightFields.size =>
      Some(leftFields ++ rightFields.zipWithIndex.collect {
        case (field, ordinal) if ordinal != rightKey => field
      })
    case _ => None

  private def sameFields(left: Plan[?], right: Plan[?]): Option[Vector[ColumnField]] =
    (known(left), known(right)) match
      case (Some(leftFields), Some(rightFields)) if Schema.same(leftFields, rightFields) =>
        Some(leftFields)
      case _ =>
        None

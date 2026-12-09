package com.ewoodbury.scarlet.core

/**
 * The element kind of a typed collection, when a plan can name it.
 *
 * A typed `map` or `filter` only becomes an element chain when the compiler can see the element
 * type and the closure declares the specialised `apply` that goes with it. The source carries no
 * schema, so the kind is stated here, where the closure is still typed. An instance exists only
 * for the five kinds the element kernels run; a pair, a triple or a wide row has none and the
 * collection keeps its [[Plan.MapOp]] and row path.
 *
 * The witness table lives here rather than in execution because both the plan builder and the
 * planner need it. [[FunctionWitness.declaredSignature]] does the reflection; this names the
 * signature.
 */
private[scarlet] trait ElemKind[A]:

  /** The column kind of one element, or none when the plan cannot name it. */
  def column: Option[ColumnKind]

  /** True when `function` declares the one-argument `apply` of `A => A`. */
  def declaresMap(function: Any): Boolean

  /** True when `function` declares the one-argument `apply` of `A => Boolean`. */
  def declaresPredicate(function: Any): Boolean

/** The fallback: a collection whose element kind a plan cannot name keeps its row path. */
private[scarlet] trait ElemKindLowPriority:

  given unknown[A]: ElemKind[A] with
    def column: Option[ColumnKind] = None
    def declaresMap(function: Any): Boolean = false
    def declaresPredicate(function: Any): Boolean = false

private[scarlet] object ElemKind extends ElemKindLowPriority:

  /** A kind whose closures are specialised on a primitive argument. */
  private def primitive[A](
      kind: ColumnKind,
      argument: Class[?],
      mapSignature: String,
      predicateSignature: String,
  ): ElemKind[A] = new ElemKind[A]:
    def column: Option[ColumnKind] = Some(kind)
    def declaresMap(function: Any): Boolean =
      FunctionWitness.declaredSignature(
        function,
        mapSignature,
        argument,
        argument,
        allowBridge = false,
      )
    def declaresPredicate(function: Any): Boolean =
      FunctionWitness.declaredSignature(
        function,
        predicateSignature,
        argument,
        classOf[Boolean],
        allowBridge = false,
      )

  /**
   * A string element. `String => String` is a plain `apply` with an erasure bridge, so both checks
   * allow one: a LambdaMetafactory spin declares `apply(String): String` and
   * `apply(Object): Object`.
   */
  private val strings: ElemKind[String] = new ElemKind[String]:
    def column: Option[ColumnKind] = Some(ColumnKind.Utf8)
    def declaresMap(function: Any): Boolean =
      FunctionWitness.declaredSignature(
        function,
        "apply",
        classOf[String],
        classOf[String],
        allowBridge = true,
      )
    def declaresPredicate(function: Any): Boolean =
      FunctionWitness.declaredSignature(
        function,
        "apply",
        classOf[String],
        classOf[Boolean],
        allowBridge = true,
      )

  given ints: ElemKind[Int] =
    primitive[Int](ColumnKind.Int32, classOf[Int], "apply$mcII$sp", "apply$mcIZ$sp")

  given longs: ElemKind[Long] =
    primitive[Long](ColumnKind.Int64, classOf[Long], "apply$mcJJ$sp", "apply$mcJZ$sp")

  given doubles: ElemKind[Double] =
    primitive[Double](ColumnKind.Float64, classOf[Double], "apply$mcDD$sp", "apply$mcDZ$sp")

  given floats: ElemKind[Float] =
    primitive[Float](ColumnKind.Float32, classOf[Float], "apply$mcFF$sp", "apply$mcFZ$sp")

  given string: ElemKind[String] = strings

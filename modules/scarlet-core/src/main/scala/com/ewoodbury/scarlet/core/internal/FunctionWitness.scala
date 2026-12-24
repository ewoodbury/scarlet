package com.ewoodbury.scarlet.core.internal

/**
 * Declared-apply witness for a one-argument function.
 *
 * A columnar plan may only run a closure whose erasure it can name. `Int => Int` is
 * `apply$mcII$sp`, `Long => Long` is `apply$mcJJ$sp`, `Double => Double` is `apply$mcDD$sp`,
 * `Float => Float` is `apply$mcFF$sp`, `String => String` is `apply`, and `Int => Long` is
 * `apply$mcJI$sp`. The check reads method descriptors and does not call the function.
 *
 * [[declaredSignature]] answers one named signature. The caller owns the mapping from its own
 * execution kind to that signature, because that table is per module. [[declaredIntToLong]] is the
 * one signature both modules name the same way.
 */
private[scarlet] object FunctionWitness:

  /**
   * True when `function` declares `apply$mcJI$sp`: an int value becoming a long value.
   *
   * This does not call `function`. A `Tuple2 => Tuple2` apply is not this method. Erasure still
   * cannot see `(Int, Int) => (Int, Long)`.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Any"))
  def declaredIntToLong(function: Any): Boolean =
    declaredSignature(function, "apply$mcJI$sp", classOf[Int], classOf[Long], allowBridge = false)

  /**
   * True when `function` declares `apply` or `specialized` from `argument` to `result`, and every
   * other one-argument `apply` is an erasure bridge. A hand-written `apply(Any): Any` beside that
   * method is not a bridge, so the plan stays on the row path. `getDeclaredMethods` ignores an
   * inherited `apply`, which also stays on the row path. This does not call `function`.
   *
   * `allowBridge` is for `String => String`. A LambdaMetafactory spin is a hidden class whose
   * `apply(String): String` and `apply(Object): Object` are both ordinary methods, not bridges.
   * The erased method counts only as an erasure bridge. A bridge with the declared string
   * signature still counts. A primitive specialized apply is the implementation, so a bridge does
   * not satisfy it.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Any"))
  private[scarlet] def declaredSignature(
      function: Any,
      specialized: String,
      argument: Class[?],
      result: Class[?],
      allowBridge: Boolean,
  ): Boolean =
    val methods = function.getClass.getDeclaredMethods
    def matches(method: java.lang.reflect.Method): Boolean =
      isDeclaredApply(method, specialized, argument, result, allowBridge)

    methods.exists(matches) &&
    !methods.exists(method =>
      isDisqualifyingApply(method, specialized, argument, result, allowBridge),
    )

  @SuppressWarnings(Array("org.wartremover.warts.Equals"))
  private def isDeclaredApply(
      method: java.lang.reflect.Method,
      specialized: String,
      argument: Class[?],
      result: Class[?],
      allowBridge: Boolean,
  ): Boolean =
    val named = method.getName == "apply" || method.getName == specialized
    val implemented = allowBridge || !method.isBridge
    named &&
    implemented &&
    method.getParameterCount == 1 &&
    method.getReturnType.eq(result) &&
    method.getParameterTypes()(0).eq(argument)

  @SuppressWarnings(Array("org.wartremover.warts.Equals"))
  private def isDisqualifyingApply(
      method: java.lang.reflect.Method,
      specialized: String,
      argument: Class[?],
      result: Class[?],
      allowBridge: Boolean,
  ): Boolean =
    method.getName == "apply" &&
      method.getParameterCount == 1 &&
      !isDeclaredApply(method, specialized, argument, result, allowBridge) &&
      !isErasureBridge(method)

  /**
   * Compiler bridge from a specialized apply to `Function1.apply`. A Scala 3 lambda's erased
   * `apply(Object): Object` is not marked as a bridge; that class is hidden, and the method is the
   * same erasure. A hand-written overload is neither.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Equals"))
  private def isErasureBridge(method: java.lang.reflect.Method): Boolean =
    val parameters = method.getParameterTypes
    val erased =
      method.getParameterCount == 1 &&
        method.getReturnType.eq(classOf[AnyRef]) &&
        parameters(0).eq(classOf[Object])
    val lambdaErasure = method.getDeclaringClass.isHidden
    erased && (method.isBridge || method.isSynthetic || lambdaErasure)

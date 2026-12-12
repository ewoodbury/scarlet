package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.FunctionWitness as Witness

/**
 * Declared-apply witness for an element function, keyed by execution kind.
 *
 * [[ColumnarPlanner]] uses [[declaredElement]] when a project or `mapValues` must declare the
 * column's signature. The signature table is the execution side of
 * [[com.ewoodbury.scarlet.core.FunctionWitness]]: `Int => Int` is `apply$mcII$sp`, `Long => Long`
 * is `apply$mcJJ$sp`, `Double => Double` is `apply$mcDD$sp`, `Float => Float` is `apply$mcFF$sp`,
 * `String => String` is `apply`, and `(Int, Int) => (Int, Int)` is `apply(Tuple2): Tuple2`.
 * Erasure gives that same `apply` to a long or string pair function. The pair kernel declines a
 * cell that is not an int. A long-pair project and a string-pair project reuse this tuple witness.
 * [[declaredElement]] stays false for long pairs and string pairs. The long kernel declines a cell
 * that is not a long. The string kernel declines a cell that is not a string or an int. The check
 * reads method descriptors and does not call the function. A primitive specialized apply is not a
 * bridge. `Boolean` has no specialized apply, so [[declaredElement]] is false for that kind and
 * does not inspect the function. [[declaredIntToLong]] is the separate `Int => Long` witness.
 * [[declaredElement]] does not call it, so an element map of that shape stays refused.
 */
private[execution] object FunctionWitness:

  /**
   * True when `function` declares `apply$mcJI$sp`: an int value becoming a long value.
   *
   * This does not call `function`. A `Tuple2 => Tuple2` apply is not this method.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Any"))
  def declaredIntToLong(function: Any): Boolean = Witness.declaredIntToLong(function)

  @SuppressWarnings(Array("org.wartremover.warts.Any"))
  def declaredElement(kind: PhysicalOp.Kind, function: Any): Boolean = kind match
    case PhysicalOp.Kind.Ints =>
      Witness.declaredSignature(
        function,
        "apply$mcII$sp",
        classOf[Int],
        classOf[Int],
        allowBridge = false,
      )
    case PhysicalOp.Kind.Longs =>
      Witness.declaredSignature(
        function,
        "apply$mcJJ$sp",
        classOf[Long],
        classOf[Long],
        allowBridge = false,
      )
    case PhysicalOp.Kind.Floats =>
      Witness.declaredSignature(
        function,
        "apply$mcDD$sp",
        classOf[Double],
        classOf[Double],
        allowBridge = false,
      )
    case PhysicalOp.Kind.Float32s =>
      Witness.declaredSignature(
        function,
        "apply$mcFF$sp",
        classOf[Float],
        classOf[Float],
        allowBridge = false,
      )
    case PhysicalOp.Kind.Strings =>
      Witness.declaredSignature(
        function,
        "apply",
        classOf[String],
        classOf[String],
        allowBridge = true,
      )
    case PhysicalOp.Kind.Pairs =>
      Witness.declaredSignature(
        function,
        "apply",
        classOf[scala.Tuple2[Any, Any]],
        classOf[scala.Tuple2[Any, Any]],
        allowBridge = true,
      )
    case PhysicalOp.Kind.Bools | PhysicalOp.Kind.Triples | PhysicalOp.Kind.LongPairs |
        PhysicalOp.Kind.LongCounts | PhysicalOp.Kind.LongTriples | PhysicalOp.Kind.StringPairs |
        PhysicalOp.Kind.StringTriples | PhysicalOp.Kind.GroupedInts |
        PhysicalOp.Kind.GroupedStrings | PhysicalOp.Kind.GroupedLongs | PhysicalOp.Kind.LongOuter |
        PhysicalOp.Kind.StringOuter | PhysicalOp.Kind.CountSums | PhysicalOp.Kind.LongCountSums |
        PhysicalOp.Kind.StringCountSums | PhysicalOp.Kind.IntLongSums |
        PhysicalOp.Kind.GroupedIntLongs | PhysicalOp.Kind.IntLongTriples |
        PhysicalOp.Kind.IntLongOuter | PhysicalOp.Kind.Columns =>
      false

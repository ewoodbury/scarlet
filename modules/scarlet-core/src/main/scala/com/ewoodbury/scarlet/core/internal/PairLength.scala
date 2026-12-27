package com.ewoodbury.scarlet.core.internal

/** Shared key/value length check for the `(Int, Int)` and `(Long, Long)` partitions. */
private[scarlet] object PairLength:

  /** Wording for a key/value length mismatch. */
  val LengthMismatch: String = "key and value arrays differ in length"

  def requireSameLength[A, B](keys: Array[A], values: Array[B]): Unit =
    require(keys.length == values.length, LengthMismatch)

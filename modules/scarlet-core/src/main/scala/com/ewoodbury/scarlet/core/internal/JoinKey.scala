package com.ewoodbury.scarlet.core.internal

/** One wide join key. The ordinal is a column of that side's schema. A null key is dropped. */
private[scarlet] final case class JoinKey(ordinal: Int)

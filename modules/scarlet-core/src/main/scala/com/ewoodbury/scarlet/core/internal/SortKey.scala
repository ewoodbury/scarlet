package com.ewoodbury.scarlet.core.internal

/**
 * One wide sort key. `descending` flips present values. A null still sorts last. The ordinal is a
 * column of the child schema.
 */
private[scarlet] final case class SortKey(ordinal: Int, descending: Boolean)

private[scarlet] object SortKey:

  def pairs(keys: Vector[SortKey]): Vector[(Int, Boolean)] =
    keys.map(key => (key.ordinal, key.descending))

  def fromPairs(keys: Vector[(Int, Boolean)]): Vector[SortKey] =
    keys.map { (ordinal, descending) => SortKey(ordinal, descending) }

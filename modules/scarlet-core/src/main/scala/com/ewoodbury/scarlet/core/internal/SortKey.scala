package com.ewoodbury.scarlet.core.internal

/**
 * One wide sort key. `descending` flips present values. A null sorts last unless `nullsFirst` asks
 * for the nulls before the present values, in either direction. The ordinal is a column of the
 * child schema.
 */
private[scarlet] final case class SortKey(
    ordinal: Int,
    descending: Boolean,
    nullsFirst: Boolean = false,
)

private[scarlet] object SortKey:

  def pairs(keys: Vector[SortKey]): Vector[(Int, Boolean)] =
    keys.map(key => (key.ordinal, key.descending))

  def fromPairs(keys: Vector[(Int, Boolean)]): Vector[SortKey] =
    keys.map { (ordinal, descending) => SortKey(ordinal, descending) }

  def triples(keys: Vector[SortKey]): Vector[(Int, Boolean, Boolean)] =
    keys.map(key => (key.ordinal, key.descending, key.nullsFirst))

  def fromTriples(keys: Vector[(Int, Boolean, Boolean)]): Vector[SortKey] =
    keys.map { case (ordinal, descending, nullsFirst) =>
      SortKey(ordinal, descending, nullsFirst)
    }

package com.ewoodbury.scarlet.core.internal

/**
 * A typed sort stored on [[Rel.Sort]].
 *
 * None of these is a wide SQL sort. The kind is unset for a sort over columns.
 */
private[scarlet] enum SortKind:

  case IntKey
  case IntValueDesc
  case LongKey
  case StringKey
  case LongValueDesc
  case StringValueDesc
  case IntLongKey
  case IntLongValueDesc

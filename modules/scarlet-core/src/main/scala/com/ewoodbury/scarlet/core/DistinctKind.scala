package com.ewoodbury.scarlet.core

/**
 * A typed distinct stored on [[Rel.Distinct]].
 *
 * This is the element distinct. The kind is unset for a distinct over columns. The element type is
 * chosen later, from the child.
 */
enum DistinctKind:

  case Element

package com.ewoodbury.scarlet.core

/**
 * A typed set operation stored on [[Rel.Union]], [[Rel.Intersect]], or [[Rel.Except]].
 *
 * This is the element operation. The kind is unset for a set operation over columns. The element
 * type is chosen later, from the children. One kind covers all three nodes: the node names the
 * operation, and `all` stays on intersect and except.
 */
enum SetKind:

  case Element

package com.ewoodbury.scarlet.core

/**
 * A typed set operation stored on [[Rel.Intersect]] or [[Rel.Except]].
 *
 * This is the element operation. The kind is unset for a set operation over columns. The element
 * type is chosen later, from the children. [[Rel.Union]] stores no kind: it is the same kindless
 * node in both shapes.
 */
enum SetKind:

  case Element

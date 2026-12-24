package com.ewoodbury.scarlet.core.internal

/**
 * The pair column a typed `keys` or `values` projects.
 *
 * A picked [[Rel.Project]] is an element plan: the rel input is [[Rel.ElemScan]] and the child
 * plan is its one source. A wide SQL project and an element-chain map leave the pick unset.
 */
private[scarlet] enum ColumnPick:
  case Key, Value

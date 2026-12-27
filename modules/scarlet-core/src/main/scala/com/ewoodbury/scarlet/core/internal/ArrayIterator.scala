package com.ewoodbury.scarlet.core.internal

import scala.collection.AbstractIterator

/** Index iterator over one array, shared by the primitive `*Arrays` partitions. */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] final class ArrayIterator[A](values: Array[A]) extends AbstractIterator[A]:

  private var index: Int = 0

  override def knownSize: Int = values.length - index

  override def hasNext: Boolean = index < values.length

  override def next(): A =
    if (index >= values.length) then throw new NoSuchElementException("next on empty iterator")
    val current = values(index)
    index += 1
    current

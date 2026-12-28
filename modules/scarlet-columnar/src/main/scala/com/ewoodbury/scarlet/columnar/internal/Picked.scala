package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.BinaryBytes

/**
 * The value at each of `slots`, or `source` itself when it is empty.
 *
 * Each type has a method of its own. Written once and inlined, five of these loops shared one
 * method that ran a few times a query, and the JVM never compiled it.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[columnar] object Picked:

  def of(slots: Array[Int], source: Array[Long]): Array[Long] =
    if source.length == 0 then source
    else
      val out = new Array[Long](slots.length)
      var row = 0
      while row < slots.length do
        out(row) = source(slots(row))
        row += 1
      out

  def of(slots: Array[Int], source: Array[Int]): Array[Int] =
    if source.length == 0 then source
    else
      val out = new Array[Int](slots.length)
      var row = 0
      while row < slots.length do
        out(row) = source(slots(row))
        row += 1
      out

  def of(slots: Array[Int], source: Array[Double]): Array[Double] =
    if source.length == 0 then source
    else
      val out = new Array[Double](slots.length)
      var row = 0
      while row < slots.length do
        out(row) = source(slots(row))
        row += 1
      out

  def of(slots: Array[Int], source: Array[Float]): Array[Float] =
    if source.length == 0 then source
    else
      val out = new Array[Float](slots.length)
      var row = 0
      while row < slots.length do
        out(row) = source(slots(row))
        row += 1
      out

  def of(slots: Array[Int], source: Array[Boolean]): Array[Boolean] =
    if source.length == 0 then source
    else
      val out = new Array[Boolean](slots.length)
      var row = 0
      while row < slots.length do
        out(row) = source(slots(row))
        row += 1
      out

  def of(slots: Array[Int], source: Array[BinaryBytes]): Array[BinaryBytes] =
    if source.length == 0 then source
    else
      val out = new Array[BinaryBytes](slots.length)
      var row = 0
      while row < slots.length do
        out(row) = source(slots(row))
        row += 1
      out

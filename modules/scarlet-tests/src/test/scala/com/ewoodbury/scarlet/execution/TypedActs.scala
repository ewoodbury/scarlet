package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.internal.{Partition, Plan}

import Executor.TypedAction

/** Test entries over [[Executor.act]], named after the typed actions the suites assert. */
object TypedActs:

  def tryRun[A](plan: Plan[A]): Option[Seq[Partition[A]]] =
    tryRun(plan, QueryContext.compatibility)

  def tryRun[A](plan: Plan[A], query: QueryContext): Option[Seq[Partition[A]]] =
    Executor.act(plan, query, TypedAction.Collect[A]())

  def tryTake[A](plan: Plan[A], n: Int): Option[Seq[A]] =
    tryTake(plan, n, QueryContext.compatibility)

  def tryTake[A](plan: Plan[A], n: Int, query: QueryContext): Option[Seq[A]] =
    Executor.act(plan, query, TypedAction.Take[A](n))

  def tryCount(plan: Plan[?]): Option[Long] =
    Executor.act(plan, QueryContext.compatibility, TypedAction.Count)

  def tryCount(plan: Plan[?], query: QueryContext): Option[Long] =
    Executor.act(plan, query, TypedAction.Count)

  def trySumInt(plan: Plan[?]): Option[Long] =
    Executor.act(plan, QueryContext.compatibility, TypedAction.SumInt)

  def trySumLong(plan: Plan[?]): Option[Long] =
    Executor.act(plan, QueryContext.compatibility, TypedAction.SumLong)

  def trySumDouble(plan: Plan[?]): Option[Double] =
    Executor.act(plan, QueryContext.compatibility, TypedAction.SumDouble)

  def trySumFloat(plan: Plan[?]): Option[Float] =
    Executor.act(plan, QueryContext.compatibility, TypedAction.SumFloat)

  def tryGroupedSum(plan: Plan[?]): Option[Long] =
    Executor.act(plan, QueryContext.compatibility, TypedAction.GroupedSum)

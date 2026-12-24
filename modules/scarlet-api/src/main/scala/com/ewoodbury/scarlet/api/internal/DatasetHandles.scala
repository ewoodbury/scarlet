package com.ewoodbury.scarlet.api.internal

import java.lang.invoke.{MethodHandle, MethodHandles, MethodType}
import java.util.concurrent.atomic.AtomicReference

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.internal.Plan

/**
 * Bridge from `api.internal` to `Dataset`'s JVM-private `make` and `read`. `Dataset` installs its
 * lookup here. Callers in package `api` keep using the package-private `DatasetBridge`; this
 * object exists so the holders do not need a public class in the exported `api` package.
 */
private[api] object DatasetHandles:
  private val lookup = new AtomicReference[Option[MethodHandles.Lookup]](None)
  private val make = new AtomicReference[Option[MethodHandle]](None)
  private val read = new AtomicReference[Option[MethodHandle]](None)

  /** Called from `Dataset`'s initializer. Not a factory and not part of the public API. */
  private[api] def install(value: MethodHandles.Lookup): Unit = lookup.set(Some(value))

  private def bind(): Unit =
    if make.get().isEmpty then
      synchronized:
        if make.get().isEmpty then
          try
            Class.forName("com.ewoodbury.scarlet.api.Dataset")
            val installed =
              lookup.get().getOrElse(throw new IllegalStateException("lookup was not installed"))
            val made = installed.findStatic(
              classOf[Dataset[?]],
              "make",
              MethodType.methodType(classOf[Dataset[?]], classOf[Plan[?]]),
            )
            val loaded = installed.findStatic(
              classOf[Dataset[?]],
              "read",
              MethodType.methodType(classOf[Plan[?]], classOf[Dataset[?]]),
            )
            read.set(Some(loaded))
            make.set(Some(made))
          catch case thrown: Exception => throw new IllegalStateException(thrown)

  private[api] def make[A](plan: Plan[A]): Dataset[A] =
    bind()
    try classOf[Dataset[A]].cast(make.get().get.invoke(plan))
    catch case thrown: Exception => throw new IllegalStateException(thrown)

  private[api] def plan[A](dataset: Dataset[A]): Plan[A] =
    bind()
    try classOf[Plan[A]].cast(read.get().get.invoke(dataset))
    catch case thrown: Exception => throw new IllegalStateException(thrown)

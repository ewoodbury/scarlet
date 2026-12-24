package com.ewoodbury.scarlet.api.internal

import java.lang.invoke.{MethodHandle, MethodHandles, MethodType}
import java.util.concurrent.atomic.AtomicReference

import com.ewoodbury.scarlet.api.Column
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Bridge from `api.internal` to `Column`'s JVM-private `make` and `read`. `Column` installs its
 * lookup here. Callers in package `api` keep using the package-private `ColumnBridge`.
 */
private[api] object ColumnHandles:
  private val lookup = new AtomicReference[Option[MethodHandles.Lookup]](None)
  private val make = new AtomicReference[Option[MethodHandle]](None)
  private val read = new AtomicReference[Option[MethodHandle]](None)

  /** Called from `Column`'s initializer. Not a factory and not part of the public API. */
  private[api] def install(value: MethodHandles.Lookup): Unit = lookup.set(Some(value))

  private def bind(): Unit =
    if make.get().isEmpty then
      synchronized:
        if make.get().isEmpty then
          try
            Class.forName("com.ewoodbury.scarlet.api.Column")
            val installed =
              lookup.get().getOrElse(throw new IllegalStateException("lookup was not installed"))
            val made = installed.findStatic(
              classOf[Column],
              "make",
              MethodType.methodType(classOf[Column], classOf[WideInput]),
            )
            val loaded = installed.findStatic(
              classOf[Column],
              "read",
              MethodType.methodType(classOf[WideInput], classOf[Column]),
            )
            read.set(Some(loaded))
            make.set(Some(made))
          catch case thrown: Exception => throw new IllegalStateException(thrown)

  private[api] def make(input: WideInput): Column =
    bind()
    try
      make.get().get.invoke(input) match
        case result: Column => result
        case _ => throw new IllegalStateException("Column.make returned a non-Column")
    catch case thrown: Exception => throw new IllegalStateException(thrown)

  private[api] def input(column: Column): WideInput =
    bind()
    try
      read.get().get.invoke(column) match
        case result: WideInput => result
        case _ => throw new IllegalStateException("Column.read returned a non-WideInput")
    catch case thrown: Exception => throw new IllegalStateException(thrown)

package com.ewoodbury.scarlet.javaapi.internal

import java.lang.invoke.{MethodHandle, MethodHandles}
import java.util.concurrent.atomic.AtomicReference

import com.ewoodbury.scarlet.core.ColumnField
import com.ewoodbury.scarlet.javaapi.Columns

/** Installed from `Columns`'s companion so the private field stays JVM-private. */
private[javaapi] object ColumnsHandles:
  private val lookup = new AtomicReference[Option[MethodHandles.Lookup]](None)
  private val getter = new AtomicReference[Option[MethodHandle]](None)

  private def ensureInstalled(): Unit =
    if getter.get().isEmpty then
      val _: Class[?] = Class.forName("com.ewoodbury.scarlet.javaapi.Columns$")

  private[javaapi] def install(value: MethodHandles.Lookup): Unit =
    val privileged = MethodHandles.privateLookupIn(classOf[Columns], value)
    lookup.set(Some(privileged))
    getter.set(
      Some(
        privileged.findGetter(
          classOf[Columns],
          "fields",
          classOf[Vector[?]],
        ),
      ),
    )

  private[javaapi] def fields(handle: Columns): Vector[ColumnField] =
    ensureInstalled()
    getter
      .get()
      .getOrElse(throw new IllegalStateException("lookup was not installed"))
      .invoke(handle) match
      case found: Vector[ColumnField] @unchecked => found
      case _ => throw new IllegalStateException("a Columns is missing its fields")

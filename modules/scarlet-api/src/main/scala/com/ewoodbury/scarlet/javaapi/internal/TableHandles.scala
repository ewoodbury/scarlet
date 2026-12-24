package com.ewoodbury.scarlet.javaapi.internal

import java.lang.invoke.{MethodHandle, MethodHandles}
import java.util.concurrent.atomic.AtomicReference

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.javaapi.Table

/** Installed from `Table`'s companion so the private field stays JVM-private. */
private[javaapi] object TableHandles:
  private val lookup = new AtomicReference[Option[MethodHandles.Lookup]](None)
  private val getter = new AtomicReference[Option[MethodHandle]](None)

  private def ensureInstalled(): Unit =
    if getter.get().isEmpty then
      val _: Class[?] = Class.forName("com.ewoodbury.scarlet.javaapi.Table$")

  private[javaapi] def install(value: MethodHandles.Lookup): Unit =
    val privileged = MethodHandles.privateLookupIn(classOf[Table], value)
    lookup.set(Some(privileged))
    getter.set(
      Some(
        privileged.findGetter(
          classOf[Table],
          "collection",
          classOf[Dataset[?]],
        ),
      ),
    )

  private[javaapi] def collection(handle: Table): Dataset[Row] =
    ensureInstalled()
    getter
      .get()
      .getOrElse(throw new IllegalStateException("lookup was not installed"))
      .invoke(handle) match
      case found: Dataset[Row] @unchecked => found
      case _ => throw new IllegalStateException("a Table is missing its data")

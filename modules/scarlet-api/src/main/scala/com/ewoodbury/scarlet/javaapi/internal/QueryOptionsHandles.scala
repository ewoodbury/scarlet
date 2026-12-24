package com.ewoodbury.scarlet.javaapi.internal

import java.lang.invoke.{MethodHandle, MethodHandles}
import java.util.concurrent.atomic.AtomicReference

import com.ewoodbury.scarlet.javaapi.QueryOptions

/** Installed from `QueryOptions`'s companion so the private field stays JVM-private. */
private[javaapi] object QueryOptionsHandles:
  private val lookup = new AtomicReference[Option[MethodHandles.Lookup]](None)
  private val getter = new AtomicReference[Option[MethodHandle]](None)

  private def ensureInstalled(): Unit =
    if getter.get().isEmpty then
      val _: Class[?] = Class.forName("com.ewoodbury.scarlet.javaapi.QueryOptions$")

  private[javaapi] def install(value: MethodHandles.Lookup): Unit =
    val privileged = MethodHandles.privateLookupIn(classOf[QueryOptions], value)
    lookup.set(Some(privileged))
    getter.set(
      Some(
        privileged.findGetter(
          classOf[QueryOptions],
          "options",
          classOf[com.ewoodbury.scarlet.core.QueryOptions],
        ),
      ),
    )

  private[javaapi] def options(handle: QueryOptions): com.ewoodbury.scarlet.core.QueryOptions =
    ensureInstalled()
    getter
      .get()
      .getOrElse(throw new IllegalStateException("lookup was not installed"))
      .invoke(handle) match
      case found: com.ewoodbury.scarlet.core.QueryOptions => found
      case _ => throw new IllegalStateException("a QueryOptions is missing its options")

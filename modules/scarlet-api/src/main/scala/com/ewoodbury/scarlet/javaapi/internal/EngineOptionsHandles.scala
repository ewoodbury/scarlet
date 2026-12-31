package com.ewoodbury.scarlet.javaapi.internal

import java.lang.invoke.{MethodHandle, MethodHandles}
import java.util.concurrent.atomic.AtomicReference

import com.ewoodbury.scarlet.javaapi.EngineOptions

/** Installed from `EngineOptions`'s companion so the private field stays JVM-private. */
private[javaapi] object EngineOptionsHandles:
  private val lookup = new AtomicReference[Option[MethodHandles.Lookup]](None)
  private val getter = new AtomicReference[Option[MethodHandle]](None)

  private def ensureInstalled(): Unit =
    if getter.get().isEmpty then
      val _: Class[?] = Class.forName("com.ewoodbury.scarlet.javaapi.EngineOptions$")

  private[javaapi] def install(value: MethodHandles.Lookup): Unit =
    val privileged = MethodHandles.privateLookupIn(classOf[EngineOptions], value)
    lookup.set(Some(privileged))
    getter.set(
      Some(
        privileged.findGetter(
          classOf[EngineOptions],
          "options",
          classOf[com.ewoodbury.scarlet.core.EngineOptions],
        ),
      ),
    )

  private[scarlet] def options(handle: EngineOptions): com.ewoodbury.scarlet.core.EngineOptions =
    ensureInstalled()
    getter
      .get()
      .getOrElse(throw new IllegalStateException("lookup was not installed"))
      .invoke(handle) match
      case found: com.ewoodbury.scarlet.core.EngineOptions => found
      case _ => throw new IllegalStateException("EngineOptions is missing its options")

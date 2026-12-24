package com.ewoodbury.scarlet.javaapi.internal

import java.lang.invoke.{MethodHandle, MethodHandles}
import java.util.concurrent.atomic.AtomicReference

import com.ewoodbury.scarlet.javaapi.ScarletEngine

/** Installed from `ScarletEngine`'s companion so the private field stays JVM-private. */
private[javaapi] object ScarletEngineHandles:
  private val lookup = new AtomicReference[Option[MethodHandles.Lookup]](None)
  private val getter = new AtomicReference[Option[MethodHandle]](None)

  private def ensureInstalled(): Unit =
    if getter.get().isEmpty then
      val _: Class[?] = Class.forName("com.ewoodbury.scarlet.javaapi.ScarletEngine$")

  private[javaapi] def install(value: MethodHandles.Lookup): Unit =
    val privileged = MethodHandles.privateLookupIn(classOf[ScarletEngine], value)
    lookup.set(Some(privileged))
    getter.set(
      Some(
        privileged.findGetter(
          classOf[ScarletEngine],
          "engine",
          classOf[com.ewoodbury.scarlet.api.ScarletEngine],
        ),
      ),
    )

  private[javaapi] def engine(handle: ScarletEngine): com.ewoodbury.scarlet.api.ScarletEngine =
    ensureInstalled()
    getter
      .get()
      .getOrElse(throw new IllegalStateException("lookup was not installed"))
      .invoke(handle) match
      case found: com.ewoodbury.scarlet.api.ScarletEngine => found
      case _ => throw new IllegalStateException("a ScarletEngine is missing its engine")

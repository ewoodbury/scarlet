package com.ewoodbury.scarlet.api.internal;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;

import com.ewoodbury.scarlet.api.Dataset;
import com.ewoodbury.scarlet.core.internal.Plan;

/**
 * Package-private bridge from {@code api.internal} to {@code Dataset}'s JVM-private {@code make}
 * and {@code read}. {@code Dataset} installs its lookup here. Callers in package {@code api} keep
 * using the package-private {@code DatasetBridge}; this class exists so the holders do not need a
 * public class in the exported {@code api} package.
 */
public final class DatasetHandles {
  private static volatile MethodHandles.Lookup lookup;
  private static volatile MethodHandle make;
  private static volatile MethodHandle read;

  private DatasetHandles() {}

  /** Called from {@code Dataset}'s initializer. Not a factory and not part of the public API. */
  public static void install(MethodHandles.Lookup value) {
    lookup = value;
  }

  private static void bind() {
    if (make != null) {
      return;
    }
    synchronized (DatasetHandles.class) {
      if (make != null) {
        return;
      }
      try {
        Class.forName("com.ewoodbury.scarlet.api.Dataset");
        MethodHandles.Lookup installed = lookup;
        if (installed == null) {
          throw new IllegalStateException("Dataset lookup was not installed");
        }
        MethodHandle made =
            installed.findStatic(
                Dataset.class, "make", MethodType.methodType(Dataset.class, Plan.class));
        MethodHandle loaded =
            installed.findStatic(
                Dataset.class, "read", MethodType.methodType(Plan.class, Dataset.class));
        read = loaded;
        make = made;
      } catch (Throwable thrown) {
        throw new IllegalStateException(thrown);
      }
    }
  }

  @SuppressWarnings("unchecked")
  static <A> Dataset<A> make(Plan<A> plan) {
    bind();
    try {
      return (Dataset<A>) make.invokeExact(plan);
    } catch (Throwable thrown) {
      throw new IllegalStateException(thrown);
    }
  }

  @SuppressWarnings("unchecked")
  static <A> Plan<A> plan(Dataset<A> dataset) {
    bind();
    try {
      return (Plan<A>) read.invokeExact(dataset);
    } catch (Throwable thrown) {
      throw new IllegalStateException(thrown);
    }
  }
}

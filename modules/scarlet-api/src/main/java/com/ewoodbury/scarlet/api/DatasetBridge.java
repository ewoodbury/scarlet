package com.ewoodbury.scarlet.api;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;

import com.ewoodbury.scarlet.core.internal.Plan;

/**
 * Builds a {@code Dataset} and reads its plan without a public {@code Dataset(Plan)} or {@code
 * plan()} member. The handles are resolved from the lookup installed by {@code Dataset}'s own
 * initializer, so those members stay JVM-private.
 */
final class DatasetBridge {
  private static volatile MethodHandle make;
  private static volatile MethodHandle read;

  private DatasetBridge() {}

  private static void bind() {
    if (make != null) {
      return;
    }
    synchronized (DatasetBridge.class) {
      if (make != null) {
        return;
      }
      try {
        Class.forName("com.ewoodbury.scarlet.api.Dataset");
        MethodHandles.Lookup lookup = DatasetHook.lookup;
        if (lookup == null) {
          throw new IllegalStateException("Dataset lookup was not installed");
        }
        MethodHandle made =
            lookup.findStatic(
                Dataset.class, "make", MethodType.methodType(Dataset.class, Plan.class));
        MethodHandle loaded =
            lookup.findStatic(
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

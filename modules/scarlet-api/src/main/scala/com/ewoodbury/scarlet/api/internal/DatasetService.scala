package com.ewoodbury.scarlet.api.internal

import java.lang.reflect.InvocationTargetException
import java.util.ServiceLoader

import com.ewoodbury.scarlet.api.internal.ExecutionModuleSpi
import com.ewoodbury.scarlet.core.internal.ExecutionService

/**
 * Package-private reflective loader and accessor for the registered [[ExecutionService]]. Kept out
 * of [[Dataset]]'s public companion; both the class and the moved actions trait reach it.
 */
private[api] object DatasetService:

  /**
   * Loads the execution module while the registry is still empty. A missing module leaves
   * registration to the caller. A load that throws is not cached, so the next action retries it.
   * The module's `initialize` is idempotent. The cause of an [[InvocationTargetException]] from
   * that call is rethrown.
   */
  private lazy val serviceLoaded: Unit = {
    val providers = ServiceLoader.load(classOf[ExecutionModuleSpi]).iterator()
    if providers.hasNext then providers.next().initialize()
    else loadReflective()
  }

  // `initialize` is static, so the reflective receiver is null.
  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def loadReflective(): Unit = {
    val module =
      try Some(Class.forName("com.ewoodbury.scarlet.execution.ExecutionModuleInit"))
      catch {
        case _: ClassNotFoundException => None
      }
    module.foreach { clazz =>
      val method = clazz.getMethod("initialize")
      try {
        method.invoke(null)
        ()
      } catch {
        case wrapped: InvocationTargetException =>
          throw wrapped.getCause
      }
    }
  }

  /**
   * The registered service. Skips the module load when a service is already installed, so a custom
   * service is never reached through a broken module.
   */
  def get: ExecutionService = {
    if (ExecutionService.unregistered) {
      serviceLoaded
    }
    ExecutionService.get
  }

  /**
   * Runs the module load unconditionally, at most once. The action path skips the load when a
   * service is already registered; a ScarletEngine needs the load even then, because the engine
   * runtime factory is installed by the same initialization.
   */
  private[api] def ensureModuleLoaded(): Unit =
    val _ = serviceLoaded

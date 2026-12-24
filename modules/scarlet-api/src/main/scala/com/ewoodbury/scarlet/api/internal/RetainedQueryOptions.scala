package com.ewoodbury.scarlet.api.internal

import java.lang.ref.{ReferenceQueue, WeakReference}
import java.util.concurrent.ConcurrentHashMap

import scala.annotation.tailrec

import com.ewoodbury.scarlet.core.QueryOptions
import com.ewoodbury.scarlet.core.internal.Plan

/**
 * The [[com.ewoodbury.scarlet.core.QueryOptions]] a plan instance was produced under, retained by
 * identity.
 *
 * `Sql.run` with options attaches them to the plan of the row result it returns, so that
 * collection's later no-options actions run under the same options. The attachment is keyed by the
 * plan instance's identity — two structurally equal plans from two runs keep separate attachments
 * — and it holds the plan weakly: an attachment dies when the plan is collected, never while the
 * plan is still reachable. A plan's transformations build new plans and do not retain; options
 * passed to an action override.
 */
private[scarlet] object RetainedQueryOptions:

  private val queue = new ReferenceQueue[Plan[?]]()
  private val retained = new ConcurrentHashMap[IdentityKey, QueryOptions]()

  /** Attaches `options` to this exact plan instance, replacing any earlier attachment of it. */
  def attach(plan: Plan[?], options: QueryOptions): Unit =
    expunge()
    val _ = retained.put(new StoredKey(plan, queue), options)

  /** The options retained for this exact plan instance, when there are any. */
  def find(plan: Plan[?]): Option[QueryOptions] =
    expunge()
    Option(retained.get(new LookupKey(plan)))

  @tailrec
  private def expunge(): Unit =
    Option(queue.poll()) match
      case Some(stale) =>
        val _ = retained.remove(stale)
        expunge()
      case None => ()

  /**
   * Identity-keyed map key with a cached hash code so expunging a cleared `StoredKey` still finds
   * its bucket and matches via `this eq that`. The two warts are suppressed because the identity
   * contract needs this exact `equals`/`hashCode` shape; `GroupList.Key` does the same.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Equals", "org.wartremover.warts.Any"))
  private sealed trait IdentityKey:
    def referentOption: Option[Plan[?]]
    val identityHash: Int

    override def equals(other: Any): Boolean =
      other match
        case that: IdentityKey =>
          (this eq that) || (for
            here <- this.referentOption
            there <- that.referentOption
          yield here eq there).getOrElse(false)
        case _ => false

    override def hashCode(): Int = identityHash

  private final class StoredKey(plan: Plan[?], refQueue: ReferenceQueue[Plan[?]])
      extends WeakReference[Plan[?]](plan, refQueue)
      with IdentityKey:
    val identityHash: Int = System.identityHashCode(plan)
    def referentOption: Option[Plan[?]] = Option(get())

  private final class LookupKey(plan: Plan[?]) extends IdentityKey:
    val identityHash: Int = System.identityHashCode(plan)
    def referentOption: Option[Plan[?]] = Some(plan)

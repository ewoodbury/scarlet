package com.ewoodbury.scarlet.api

import java.lang.ref.WeakReference
import java.util.{Collections, WeakHashMap}

import com.ewoodbury.scarlet.core.{Plan, QueryOptions}

/**
 * The [[com.ewoodbury.scarlet.core.QueryOptions]] a plan instance was produced under, retained by
 * identity.
 *
 * `Sql.run` with options attaches them to the plan of the row result it returns, so that
 * collection's later no-options actions run under the same options. The attachment is keyed by the
 * plan instance's identity — two structurally equal plans from two runs keep separate attachments
 * — and it holds the plan weakly: an attachment dies with the plan it keys. A plan's
 * transformations build new plans and do not retain; options passed to an action override.
 */
private[scarlet] object RetainedQueryOptions:

  private val retained: java.util.Map[IdentityKey, QueryOptions] =
    Collections.synchronizedMap(new WeakHashMap[IdentityKey, QueryOptions]())

  /** Attaches `options` to this exact plan instance, replacing any earlier attachment of it. */
  def attach(plan: Plan[?], options: QueryOptions): Unit =
    val _ = retained.put(new IdentityKey(plan), options)

  /** The options retained for this exact plan instance, when there are any. */
  def find(plan: Plan[?]): Option[QueryOptions] =
    Option(retained.get(new IdentityKey(plan)))

  /**
   * A weak map key that follows its referent's identity: a cleared key matches nothing, and the
   * weak map purges it lazily like any weak entry. The two warts are suppressed because the
   * identity contract needs this exact `equals`/`hashCode` shape; `GroupList.Key` does the same.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Equals", "org.wartremover.warts.Any"))
  private final class IdentityKey(plan: Plan[?]) extends WeakReference[Plan[?]](plan):

    override def equals(other: Any): Boolean =
      other match
        case that: IdentityKey => Option(this.get()).exists(here => here eq that.get())
        case _ => false

    override def hashCode(): Int =
      Option(this.get()).fold(0)(referent => System.identityHashCode(referent))

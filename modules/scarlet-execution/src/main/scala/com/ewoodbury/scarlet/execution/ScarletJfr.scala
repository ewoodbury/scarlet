package com.ewoodbury.scarlet.execution

import jdk.jfr.*

import com.ewoodbury.scarlet.columnar.internal.SpillPublish

/**
 * Zero-dependency Java Flight Recorder events for query and stage lifecycle, columnar fallbacks to
 * the row path, and spill writes.
 *
 * Every emit method checks that a recorder exists and that the event type is enabled before it
 * constructs an event, so a process with no recording has no event allocation on these paths.
 * Event classes stay internal to `scarlet`; their names and fields are the JFR surface.
 *
 * Asking for an event type registers it by reflection, which loads about 150 classes. A process
 * that never records does not pay for that in its first query: [[Types]] is first touched after a
 * recording, a stream, or `jcmd JFR.start` has made the recorder. An event type that is registered
 * after a recording started still takes the settings of that recording.
 */
private[scarlet] object ScarletJfr:

  private object Types:
    val queryStart: EventType = EventType.getEventType(classOf[ScarletQueryStart])
    val queryEnd: EventType = EventType.getEventType(classOf[ScarletQueryEnd])
    val stageStart: EventType = EventType.getEventType(classOf[ScarletStageStart])
    val stageEnd: EventType = EventType.getEventType(classOf[ScarletStageEnd])
    val fallback: EventType = EventType.getEventType(classOf[ScarletFallback])
    val spillWrite: EventType = EventType.getEventType(classOf[ScarletSpillWrite])

  installSpillHook()

  def queryStartEnabled: Boolean =
    FlightRecorder.isInitialized && Types.queryStart.isEnabled

  def queryEndEnabled: Boolean =
    FlightRecorder.isInitialized && Types.queryEnd.isEnabled

  def stageStartEnabled: Boolean =
    FlightRecorder.isInitialized && Types.stageStart.isEnabled

  def stageEndEnabled: Boolean =
    FlightRecorder.isInitialized && Types.stageEnd.isEnabled

  private def spillWriteEnabled: Boolean =
    FlightRecorder.isInitialized && Types.spillWrite.isEnabled

  def installSpillHook(): Unit =
    SpillPublish.install(new SpillHook)

  private final class SpillHook extends SpillPublish.Hook:
    def enabled: Boolean = spillWriteEnabled
    def note(queryId: String, kind: String, bytes: Long): Unit =
      spillWrite(queryId, kind, bytes)

  def queryStart(queryId: String, jobId: Long): Unit =
    if queryStartEnabled then
      val event = new ScarletQueryStart
      event.queryId = queryId
      event.jobId = jobId
      event.commit()

  def queryEnd(
      queryId: String,
      jobId: Long,
      outcome: String,
      durationNanos: Long,
      fallbackCount: Int,
  ): Unit =
    if queryEndEnabled then
      val event = new ScarletQueryEnd
      event.queryId = queryId
      event.jobId = jobId
      event.outcome = outcome
      event.durationNanos = durationNanos
      event.fallbackCount = fallbackCount
      event.commit()

  def stageStart(
      queryId: String,
      stageId: Int,
      shuffle: Boolean,
      operation: String,
      inputPartitions: Int,
  ): Unit =
    if stageStartEnabled then
      val event = new ScarletStageStart
      event.queryId = queryId
      event.stageId = stageId
      event.shuffle = shuffle
      event.operation = operation
      event.inputPartitions = inputPartitions
      event.commit()

  def stageEnd(
      queryId: String,
      stageId: Int,
      shuffle: Boolean,
      operation: String,
      inputPartitions: Int,
      outputPartitions: Int,
      outcome: String,
      durationNanos: Long,
  ): Unit =
    if stageEndEnabled then
      val event = new ScarletStageEnd
      event.queryId = queryId
      event.stageId = stageId
      event.shuffle = shuffle
      event.operation = operation
      event.inputPartitions = inputPartitions
      event.outputPartitions = outputPartitions
      event.outcome = outcome
      event.durationNanos = durationNanos
      event.commit()

  def fallback(queryId: String, reason: String): Unit =
    if FlightRecorder.isInitialized && Types.fallback.isEnabled then
      val event = new ScarletFallback
      event.queryId = queryId
      event.reason = reason
      event.commit()

  def spillWrite(queryId: String, kind: String, bytes: Long): Unit =
    if spillWriteEnabled then
      val event = new ScarletSpillWrite
      event.queryId = queryId
      event.kind = kind
      event.bytes = bytes
      event.commit()

@Name("scarlet.QueryStart")
@Label("Scarlet Query Start")
@Description("A Scarlet query action started.")
@Category(Array("Scarlet"))
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] final class ScarletQueryStart extends Event:
  @Label("Query ID")
  var queryId: String = ""

  @Label("Job ID")
  var jobId: Long = 0L

@Name("scarlet.QueryEnd")
@Label("Scarlet Query End")
@Description("A Scarlet query action finished.")
@Category(Array("Scarlet"))
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] final class ScarletQueryEnd extends Event:
  @Label("Query ID")
  var queryId: String = ""

  @Label("Job ID")
  var jobId: Long = 0L

  @Label("Outcome")
  var outcome: String = ""

  @Label("Duration (ns)")
  var durationNanos: Long = 0L

  @Label("Fallback Count")
  var fallbackCount: Int = 0

@Name("scarlet.StageStart")
@Label("Scarlet Stage Start")
@Description("A Scarlet execution stage started.")
@Category(Array("Scarlet"))
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] final class ScarletStageStart extends Event:
  @Label("Query ID")
  var queryId: String = ""

  @Label("Stage ID")
  var stageId: Int = 0

  @Label("Shuffle Stage")
  var shuffle: Boolean = false

  @Label("Operation")
  var operation: String = ""

  @Label("Input Partitions")
  var inputPartitions: Int = 0

@Name("scarlet.StageEnd")
@Label("Scarlet Stage End")
@Description("A Scarlet execution stage finished.")
@Category(Array("Scarlet"))
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] final class ScarletStageEnd extends Event:
  @Label("Query ID")
  var queryId: String = ""

  @Label("Stage ID")
  var stageId: Int = 0

  @Label("Shuffle Stage")
  var shuffle: Boolean = false

  @Label("Operation")
  var operation: String = ""

  @Label("Input Partitions")
  var inputPartitions: Int = 0

  @Label("Output Partitions")
  var outputPartitions: Int = 0

  @Label("Outcome")
  var outcome: String = ""

  @Label("Duration (ns)")
  var durationNanos: Long = 0L

@Name("scarlet.Fallback")
@Label("Scarlet Columnar Fallback")
@Description("A columnar kernel refused a plan at run time and the query fell back to rows.")
@Category(Array("Scarlet"))
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] final class ScarletFallback extends Event:
  @Label("Query ID")
  var queryId: String = ""

  @Label("Reason")
  var reason: String = ""

@Name("scarlet.SpillWrite")
@Label("Scarlet Spill Write")
@Description("A Scarlet spill store published one spill file.")
@Category(Array("Scarlet"))
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] final class ScarletSpillWrite extends Event:
  @Label("Query ID")
  var queryId: String = ""

  @Label("Kind")
  var kind: String = ""

  @Label("Bytes")
  var bytes: Long = 0L

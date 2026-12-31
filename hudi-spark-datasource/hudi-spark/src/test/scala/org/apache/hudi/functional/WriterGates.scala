/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hudi.functional

import org.apache.hudi.client.WriteStatus
import org.apache.hudi.client.validator.SparkPreCommitValidator
import org.apache.hudi.common.data.HoodieData
import org.apache.hudi.common.engine.HoodieEngineContext
import org.apache.hudi.config.{HoodiePreCommitValidatorConfig, HoodieWriteConfig}
import org.apache.hudi.exception.HoodieValidationException
import org.apache.hudi.functional.WriteScenarioTestUtils.tableMetaClient
import org.apache.hudi.table.HoodieSparkTable
import org.apache.hudi.table.action.HoodieWriteMetadata

import org.apache.spark.sql.{Dataset, Row}
import org.junit.jupiter.api.Assertions.{assertTrue, fail}

import java.util.concurrent.{Callable, ConcurrentHashMap, CountDownLatch, Executors, ExecutorService, Future, TimeUnit}

import scala.collection.JavaConverters._

/**
 * Gates that hold a datasource write after it writes its files and before it commits, so that a test orders
 * concurrent writers without timing. A write opts in with [[WriterGates.gateOpts]]: its pre-commit validator records
 * the instant of the write, signals that the write reached the gate, and waits until the test releases the gate.
 *
 * A gate holds only a write that runs the pre-commit validators. The commit action executors of the write client run
 * them after writing the files of an insert, upsert, delete or bulk insert; the bulk insert of the row writer does not,
 * so a held bulk insert turns the row writer off. Gates are keyed by base path and name, so a writer of one test never
 * opens a gate of another.
 */
object WriterGates {

  val GateKey = "hoodie.test.writer.gate"

  /** Bound of every wait on a gate or a writer, in minutes. */
  val TimeoutMinutes = 2L

  final class Gate {
    val reached = new CountDownLatch(1)
    val released = new CountDownLatch(1)
    @volatile var instant: String = _
  }

  private val gates = new ConcurrentHashMap[String, Gate]()

  def reset(): Unit = gates.clear()

  private def key(basePath: String, name: String): String = s"$basePath#$name"

  private def gate(basePath: String, name: String): Gate =
    Option(gates.get(key(basePath, name))).getOrElse(throw new IllegalStateException(s"no writer started at gate $name"))

  /** Write options that hold the write at the gate of the given name. */
  def gateOpts(basePath: String, name: String): Map[String, String] = Map(
    HoodiePreCommitValidatorConfig.VALIDATOR_CLASS_NAMES.key -> classOf[GatedPreCommitValidator[_]].getName,
    GateKey -> key(basePath, name))

  /** The gate a write holds at, for the validator. */
  private[functional] def gateOf(gateKey: String): Option[Gate] = Option(gates.get(gateKey))

  /**
   * Opens the gate of the given name and runs the write on a thread of the executor. The future holds the failure of
   * the write, if any. A write that fails before its gate opens the wait on the gate, so that [[awaitGate]] reports the
   * failure instead of timing out.
   */
  def startWriter(executor: ExecutorService, basePath: String, name: String)(write: => Unit): Future[Option[Throwable]] = {
    val gate = new Gate
    if (gates.putIfAbsent(key(basePath, name), gate) != null) {
      throw new IllegalStateException(s"gate $name is in use")
    }
    executor.submit(new Callable[Option[Throwable]] {
      override def call(): Option[Throwable] = try {
        write
        None
      } catch {
        case e: Throwable =>
          gate.reached.countDown()
          Some(e)
      }
    })
  }

  /** Waits until the write is at its gate and returns the instant of the write, which is inflight at that point. */
  def awaitGate(basePath: String, name: String, writer: Future[Option[Throwable]]): String = {
    assertTrue(gate(basePath, name).reached.await(TimeoutMinutes, TimeUnit.MINUTES), s"writer $name did not reach its gate")
    val instant = gate(basePath, name).instant
    if (instant == null) {
      fail[Unit](s"writer $name failed before its gate", writer.get(TimeoutMinutes, TimeUnit.MINUTES).orNull)
    }
    val pending = tableMetaClient(basePath).getActiveTimeline.filterInflightsAndRequested.getInstants.asScala
    assertTrue(pending.exists(i => i.requestedTime == instant && i.isInflight), s"$instant is not inflight: $pending")
    instant
  }

  def release(basePath: String, name: String): Unit = gate(basePath, name).released.countDown()

  def awaitSuccess(writer: Future[Option[Throwable]]): Unit =
    writer.get(TimeoutMinutes, TimeUnit.MINUTES).foreach(e => throw new AssertionError("the write failed", e))

  def awaitFailure(writer: Future[Option[Throwable]]): Throwable =
    writer.get(TimeoutMinutes, TimeUnit.MINUTES).getOrElse(fail[Throwable]("the write succeeded"))

  def hasCause(e: Throwable, cause: Class[_ <: Throwable]): Boolean =
    Iterator.iterate(e)(_.getCause).takeWhile(_ != null).exists(cause.isInstance)

  /**
   * Runs the body with an executor for the writers. Releases every gate, shuts the executor down and waits for its
   * threads to end, also when the body fails; a failure of the body is not replaced by a failure to end the writers.
   */
  def withWriters[T](threads: Int)(body: ExecutorService => T): T = {
    val executor = Executors.newFixedThreadPool(threads)
    var failure: Throwable = null
    try {
      body(executor)
    } catch {
      case e: Throwable =>
        failure = e
        throw e
    } finally {
      gates.values.asScala.foreach(_.released.countDown())
      executor.shutdown()
      if (!executor.awaitTermination(TimeoutMinutes, TimeUnit.MINUTES)) {
        val notEnded = new IllegalStateException("the writers did not end")
        if (failure == null) {
          throw notEnded
        }
        failure.addSuppressed(notEnded)
      }
    }
  }
}

/** The pre-commit validator that holds a write at the gate its write options name. */
class GatedPreCommitValidator[T](table: HoodieSparkTable[T], context: HoodieEngineContext, config: HoodieWriteConfig)
  extends SparkPreCommitValidator[T, AnyRef, AnyRef, HoodieData[WriteStatus]](table, context, config) {

  override def validate(instantTime: String, writeResult: HoodieWriteMetadata[HoodieData[WriteStatus]],
                        before: Dataset[Row], after: Dataset[Row]): Unit = {
    val gateKey = getWriteConfig.getString(WriterGates.GateKey)
    val gate = WriterGates.gateOf(gateKey).getOrElse(throw new HoodieValidationException(s"no gate $gateKey"))
    gate.instant = instantTime
    gate.reached.countDown()
    if (!gate.released.await(WriterGates.TimeoutMinutes, TimeUnit.MINUTES)) {
      throw new HoodieValidationException(s"the gate of $instantTime was not released")
    }
  }

  override protected def validateRecordsBeforeAndAfter(before: Dataset[Row], after: Dataset[Row],
                                                       partitionsAffected: java.util.Set[String]): Unit = {}
}

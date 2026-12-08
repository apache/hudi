/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hudi.table.action.clean;

import org.apache.hudi.avro.model.HoodieActionInstant;
import org.apache.hudi.avro.model.HoodieCleanFileInfo;
import org.apache.hudi.avro.model.HoodieCleanerPlan;
import org.apache.hudi.client.common.HoodieJavaEngineContext;
import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.model.HoodieCleaningPolicy;
import org.apache.hudi.common.model.HoodieFailedWritesCleaningPolicy;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.model.WriteConcurrencyMode;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.timeline.HoodieActiveTimeline;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.testutils.HoodieTestUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.config.HoodieCleanConfig;
import org.apache.hudi.config.HoodieLockConfig;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.core.transaction.lock.InProcessLockProvider;
import org.apache.hudi.exception.HoodieIOException;
import org.apache.hudi.table.HoodieJavaTable;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.spy;

class TestConcurrentPendingClean {
  private static final String CLEAN = "002";

  @TempDir
  Path basePath;
  private HoodieWriteConfig config;
  private HoodieJavaEngineContext context;
  private HoodieTableMetaClient metaClient;
  private HoodieInstant requested;
  private Path obsolete;

  @BeforeEach
  void setUp() throws IOException {
    metaClient = HoodieTestUtils.init(basePath.toString(), HoodieTableType.COPY_ON_WRITE);
    context = new HoodieJavaEngineContext(metaClient.getStorageConf());
    config = HoodieWriteConfig.newBuilder().withPath(basePath.toString())
        .withWriteConcurrencyMode(WriteConcurrencyMode.OPTIMISTIC_CONCURRENCY_CONTROL)
        .withLockConfig(HoodieLockConfig.newBuilder().withLockProvider(InProcessLockProvider.class).build())
        .withCleanConfig(HoodieCleanConfig.newBuilder().withFailedWritesCleaningPolicy(HoodieFailedWritesCleaningPolicy.LAZY).build())
        .withMetadataConfig(HoodieMetadataConfig.newBuilder().enable(false).build()).build();
    obsolete = Files.createFile(Files.createDirectories(basePath.resolve("p")).resolve("obsolete.parquet"));
    requested = metaClient.createNewInstant(HoodieInstant.State.REQUESTED, HoodieTimeline.CLEAN_ACTION, CLEAN);
    HoodieCleanerPlan plan = new HoodieCleanerPlan(new HoodieActionInstant("001", HoodieTimeline.COMMIT_ACTION, HoodieInstant.State.COMPLETED.name()),
        "001", HoodieCleaningPolicy.KEEP_LATEST_COMMITS.name(), Collections.emptyMap(), CleanPlanner.LATEST_CLEAN_PLAN_VERSION,
        Collections.singletonMap("p", Collections.singletonList(new HoodieCleanFileInfo(obsolete.toString(), false))),
        Collections.emptyList(), Collections.emptyMap());
    metaClient.getActiveTimeline().saveToCleanRequested(requested, Option.of(plan));
  }

  @Test
  void staleRequestedCleanYieldsToWinnerAndFreshRunResumesInflight() {
    HoodieJavaTable<?> staleWriter = HoodieJavaTable.create(config, context);
    assertTrue(staleWriter.getCleanTimeline().containsInstant(requested));

    // Writer one has claimed the request and has not finished. Writer two retained its
    // pre-transition timeline. Drive this interleaving explicitly instead of relying on sleeps.
    HoodieInstant inflight = metaClient.getActiveTimeline().transitionCleanRequestedToInflight(requested);
    assertNull(staleWriter.clean(context, CLEAN));
    assertTrue(metaClient.reloadActiveTimeline().getCleanerTimeline().containsInstant(inflight));
    assertTrue(Files.exists(obsolete));

    // Even if writer one exited, the next writer that actually discovers INFLIGHT can recover.
    HoodieJavaTable<?> recoveryWriter = HoodieJavaTable.create(config, context);
    assertEquals(1, recoveryWriter.clean(context, CLEAN).getTotalFilesDeleted());
    assertFalse(Files.exists(obsolete));
    assertEquals(1, metaClient.reloadActiveTimeline().getCleanerTimeline().filterCompletedInstants().countInstants());
  }

  @Test
  void unrelatedTransitionFailureStillEscapesAndRequestCanBeRetried() {
    HoodieJavaTable<?> writer = spy(HoodieJavaTable.create(config, context));
    HoodieActiveTimeline timeline = spy(writer.getActiveTimeline());
    HoodieIOException failure = new HoodieIOException("storage write failed");
    doThrow(failure).when(timeline).transitionCleanRequestedToInflight(requested);
    doReturn(timeline).when(writer).getActiveTimeline();

    assertSame(failure, assertThrows(HoodieIOException.class, () -> writer.clean(context, CLEAN)));
    assertTrue(metaClient.reloadActiveTimeline().getCleanerTimeline().containsInstant(requested));
    assertNotNull(HoodieJavaTable.create(config, context).clean(context, CLEAN));
    assertFalse(Files.exists(obsolete));
  }
}

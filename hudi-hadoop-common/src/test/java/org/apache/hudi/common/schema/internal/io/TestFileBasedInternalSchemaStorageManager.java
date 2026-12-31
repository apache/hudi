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

package org.apache.hudi.common.schema.internal.io;

import org.apache.hudi.common.schema.internal.InternalSchema;
import org.apache.hudi.common.schema.internal.Types;
import org.apache.hudi.common.schema.internal.utils.SerDeHelper;
import org.apache.hudi.common.table.timeline.HoodieActiveTimeline;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.testutils.HoodieCommonTestHarness;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.storage.StoragePath;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;

import static org.apache.hudi.common.testutils.HoodieTestUtils.INSTANT_GENERATOR;
import static org.apache.hudi.common.testutils.HoodieTestUtils.TIMELINE_FACTORY;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests {@link FileBasedInternalSchemaStorageManager}.
 */
public class TestFileBasedInternalSchemaStorageManager extends HoodieCommonTestHarness {
  private HoodieActiveTimeline timeline;

  @BeforeEach
  public void setUp() throws Exception {
    initMetaClient();
  }

  @AfterEach
  public void tearDown() throws Exception {
    cleanMetaClient();
  }

  @Test
  public void testPersistAndReadHistorySchemaStr() throws IOException {
    timeline = TIMELINE_FACTORY.createActiveTimeline(metaClient);
    FileBasedInternalSchemaStorageManager fm = new FileBasedInternalSchemaStorageManager(metaClient);
    InternalSchema currentSchema = getSimpleSchema();
    currentSchema.setSchemaId(0L);
    // save first schema.
    fm.persistHistorySchemaStr("0000", SerDeHelper.inheritSchemas(currentSchema, ""));
    // Simulate commit.
    simulateCommit("0000");
    metaClient.reloadActiveTimeline();
    // try to read schema
    InternalSchema readSchema = fm.getSchemaByKey("0").get();
    assertEquals(currentSchema, readSchema);
    // save history schema again
    InternalSchema secondSchema = getSimpleSchema();
    secondSchema.setSchemaId(1L);
    fm.persistHistorySchemaStr("0001", SerDeHelper.inheritSchemas(secondSchema, fm.getHistorySchemaStr()));
    // Simulate commit.
    simulateCommit("0001");
    metaClient.reloadActiveTimeline();
    // try to read schema
    assertEquals(secondSchema, fm.getSchemaByKey("1").get());

    // test write failed and residual file clean.
    InternalSchema thirdSchema = getSimpleSchema();
    thirdSchema.setSchemaId(2L);
    fm.persistHistorySchemaStr("0002", SerDeHelper.inheritSchemas(thirdSchema, fm.getHistorySchemaStr()));
    // do not simulate commit "0002", so current save file will be residual files.
    // try 4st persist
    InternalSchema lastSchema = getSimpleSchema();
    lastSchema.setSchemaId(3L);
    fm.persistHistorySchemaStr("0004", SerDeHelper.inheritSchemas(lastSchema, fm.getHistorySchemaStr()));
    simulateCommit("0004");
    metaClient.reloadActiveTimeline();
    // now the residual file created by 3st persist should be removed.
    File f = new File(metaClient.getSchemaFolderName() + File.separator + "0002.schemacommit");
    assertTrue(!f.exists());
    assertEquals(currentSchema, fm.getSchemaByKey("0").get());
    assertEquals(secondSchema, fm.getSchemaByKey("1").get());
    assertEquals(lastSchema, fm.getSchemaByKey("3").get());
  }

  @ParameterizedTest
  @ValueSource(strings = {"0002.schemacommit", "0002_0003.schemacommit"})
  public void testCleanupDuringSchemaPublication(String fileName) {
    FileBasedInternalSchemaStorageManager manager = new FileBasedInternalSchemaStorageManager(metaClient);
    StoragePath folder = new StoragePath(metaClient.getSchemaFolderName());
    StoragePath legacy = new StoragePath(folder, "0001.schemacommit");
    metaClient.getStorage().createImmutableFileInPath(legacy, Option.of(out -> out.write("previous".getBytes(StandardCharsets.UTF_8))), true);
    simulateCommit("0001");
    metaClient.reloadActiveTimeline();

    StoragePath current = new StoragePath(folder, fileName);
    // Run cleanup while the writer still owns the temporary file, before the atomic rename.
    metaClient.getStorage().createImmutableFileInPath(current, Option.of(out -> {
      out.write("current".getBytes(StandardCharsets.UTF_8));
      manager.persistHistorySchemaStr("0004", "pending");
      manager.cleanOldFiles(Collections.emptyList());
      assertEquals("previous", manager.getHistorySchemaStrByGivenValidCommits(Arrays.asList("0001", "0002")));
    }), true);
    assertEquals("current", manager.getHistorySchemaStrByGivenValidCommits(Arrays.asList("0001", "0002")));
    assertEquals("previous", manager.getHistorySchemaStr());
  }

  @ParameterizedTest
  @ValueSource(strings = {"0001.schemacommit.1234", "invalid.schemacommit.4ba6c4d9-53b1-4abf-9fb1-f42e87d8239b"})
  public void testMalformedSchemaFileStillFailsCleanup(String fileName) throws IOException {
    StoragePath malformed = new StoragePath(metaClient.getSchemaFolderName(), fileName);
    metaClient.getStorage().createNewFile(malformed);
    FileBasedInternalSchemaStorageManager manager = new FileBasedInternalSchemaStorageManager(metaClient);
    assertThrows(IllegalArgumentException.class, () -> manager.persistHistorySchemaStr("0002", "pending"));
    assertThrows(IllegalArgumentException.class, () -> manager.cleanOldFiles(Collections.emptyList()));
  }

  private void simulateCommit(String commitTime) {
    if (timeline == null) {
      timeline = TIMELINE_FACTORY.createActiveTimeline(metaClient);
    }
    HoodieInstant instant = INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.REQUESTED, HoodieTimeline.COMMIT_ACTION, commitTime);
    timeline.createNewInstant(instant);
    timeline.transitionRequestedToInflight(instant, Option.empty());
    timeline.saveAsComplete(INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.INFLIGHT, instant.getAction(), instant.requestedTime()),
        Option.empty());
  }

  private InternalSchema getSimpleSchema() {
    Types.RecordType record = Types.RecordType.get(Arrays.asList(new Types.Field[] {
        Types.Field.get(0, "bool", Types.BooleanType.get()),
        Types.Field.get(1, "int", Types.IntType.get()),
    }));
    return new InternalSchema(record);
  }
}


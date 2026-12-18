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

package org.apache.hudi.table.action.commit;

import org.apache.hudi.client.HoodieJavaWriteClient;
import org.apache.hudi.client.WriteStatus;
import org.apache.hudi.common.config.RecordMergeMode;
import org.apache.hudi.common.engine.EngineType;
import org.apache.hudi.common.model.HoodieAvroIndexedRecord;
import org.apache.hudi.common.model.HoodieKey;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.schema.internal.Types;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.TableSchemaResolver;
import org.apache.hudi.common.testutils.HoodieTestUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.exception.ExceptionUtil;
import org.apache.hudi.exception.HoodieUpsertException;
import org.apache.hudi.exception.SchemaCompatibilityException;
import org.apache.hudi.testutils.HoodieJavaClientTestHarness;

import org.apache.avro.generic.IndexedRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Properties;

import static org.apache.hudi.common.table.timeline.HoodieTimeline.COMMIT_ACTION;
import static org.apache.hudi.common.testutils.HoodieTestUtils.createSimpleRecord;
import static org.apache.hudi.common.testutils.SchemaTestUtil.getSchemaFromResource;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests for schema evolution client api.
 */
public class TestSchemaEvolutionClient extends HoodieJavaClientTestHarness {

  private static final HoodieSchema SCHEMA = getSchemaFromResource(TestSchemaEvolutionClient.class, "/exampleSchema.avsc");

  @Override
  protected void initMetaClient() throws IOException {
    // `time` is the ordering field, under event time ordering
    Properties props = new Properties();
    props.setProperty(HoodieTableConfig.ORDERING_FIELDS.key(), "time");
    props.setProperty(HoodieTableConfig.RECORD_MERGE_MODE.key(), RecordMergeMode.EVENT_TIME_ORDERING.name());
    metaClient = HoodieTestUtils.init(storageConf, basePath, getTableType(), props);
  }

  @BeforeEach
  public void setUpClient() throws IOException {
    HoodieJavaWriteClient<IndexedRecord> writeClient = getWriteClient();
    this.writeClient = writeClient;
    prepareTable(writeClient);
  }

  @AfterEach
  public void closeClient() {
    if (writeClient != null) {
      writeClient.close();
    }
  }

  @Test
  public void testUpdateColumnType() {
    writeClient.updateColumnType("number", Types.LongType.get());
    assertEquals(Types.LongType.get(), getFieldByName("number").type());
  }

  @Test
  public void testOrderingFieldSchemaChangeRejected() {
    assertEquals(RecordMergeMode.EVENT_TIME_ORDERING, metaClient.getTableConfig().getRecordMergeMode());
    assertEquals(Collections.singletonList("time"), metaClient.getTableConfig().getOrderingFields());
    int instantCount = metaClient.reloadActiveTimeline().countInstants();

    SchemaCompatibilityException exception = assertThrows(SchemaCompatibilityException.class,
        () -> writeClient.updateColumnType("time", Types.DateType.get()));
    assertEquals("Ordering field 'time' cannot change type from 'string' to 'date'. "
        + "The type of an ordering field cannot be changed after the table is created.", exception.getMessage());
    for (Executable dropOrRename : Arrays.<Executable>asList(
        () -> writeClient.deleteColumns("time"),
        () -> writeClient.renameColumn("time", "event_time"))) {
      exception = assertThrows(SchemaCompatibilityException.class, dropOrRename);
      assertEquals("Ordering field 'time' cannot be renamed or dropped.", exception.getMessage());
    }
    // The rejected changes leave no instant on the timeline
    assertEquals(instantCount, metaClient.reloadActiveTimeline().countInstants());

    // Other columns can still change type
    writeClient.updateColumnType("number", Types.LongType.get());
    assertEquals(instantCount + 1, metaClient.reloadActiveTimeline().countInstants());
    assertEquals(Types.LongType.get(), getFieldByName("number").type());
    assertEquals(Types.StringType.get(), getFieldByName("time").type());
  }

  @Test
  public void testDeleteWithOrderingFieldTypeChangeRejected() {
    HoodieKey key = createSimpleRecord("1", "2000-01-01T00:00:00.000Z", 1).getKey();

    // A delete with the table schema works
    String instantTime = writeClient.startCommit();
    List<WriteStatus> writeStatuses = writeClient.delete(new ArrayList<>(Collections.singletonList(key)), instantTime);
    assertTrue(writeClient.commit(instantTime, writeStatuses, Option.empty(), COMMIT_ACTION, Collections.emptyMap()));
    assertEquals(1, writeStatuses.stream().mapToLong(status -> status.getStat().getNumDeletes()).sum());

    // A delete commits its writer schema as the table schema, so it cannot change the type of the ordering field
    String retypedSchema = SCHEMA.toString().replace("\"name\":\"time\",\"type\":\"string\"", "\"name\":\"time\",\"type\":\"long\"");
    assertNotEquals(SCHEMA.toString(), retypedSchema);
    try (HoodieJavaWriteClient<IndexedRecord> retypedClient = getWriteClient(retypedSchema)) {
      String retypedInstantTime = retypedClient.startCommit();
      HoodieUpsertException exception = assertThrows(HoodieUpsertException.class,
          () -> retypedClient.delete(new ArrayList<>(Collections.singletonList(key)), retypedInstantTime));
      assertEquals("Ordering field 'time' cannot change type from 'string' to 'long'. "
          + "The type of an ordering field cannot be changed after the table is created.", ExceptionUtil.getRootCause(exception).getMessage());
    }
  }

  private HoodieJavaWriteClient<IndexedRecord> getWriteClient() {
    return getWriteClient(SCHEMA.toString());
  }

  private HoodieJavaWriteClient<IndexedRecord> getWriteClient(String schema) {
    HoodieWriteConfig config = HoodieWriteConfig.newBuilder()
        .withEngineType(EngineType.JAVA)
        .withPath(basePath)
        .withSchema(schema)
        .withProps(Collections.singletonMap(HoodieWriteConfig.TBL_NAME.key(), "hoodie_test_table"))
        .build();
    return new HoodieJavaWriteClient<>(context, config);
  }

  private void prepareTable(HoodieJavaWriteClient<IndexedRecord> writeClient) {
    String commitTime = writeClient.startCommit();
    HoodieAvroIndexedRecord record = createSimpleRecord("1", "2000-01-01T00:00:00.000Z", 1);
    writeClient.commit(commitTime, writeClient.insert(Collections.singletonList(record), commitTime), Option.empty(), COMMIT_ACTION, Collections.emptyMap());
  }

  private Types.Field getFieldByName(String fieldName) {
    return new TableSchemaResolver(metaClient)
        .getTableInternalSchemaFromCommitMetadata()
        .get()
        .findField(fieldName);
  }
}

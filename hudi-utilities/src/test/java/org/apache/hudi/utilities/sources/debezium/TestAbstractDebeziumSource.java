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

package org.apache.hudi.utilities.sources.debezium;

import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.model.debezium.DebeziumConstants;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.utilities.UtilHelpers;
import org.apache.hudi.utilities.ingestion.HoodieIngestionMetrics;
import org.apache.hudi.utilities.schema.SchemaProvider;
import org.apache.hudi.utilities.schema.SchemaRegistryProvider;
import org.apache.hudi.utilities.sources.InputBatch;
import org.apache.hudi.utilities.streamer.DefaultStreamContext;
import org.apache.hudi.utilities.streamer.SourceFormatAdapter;
import org.apache.hudi.utilities.testutils.KafkaTestUtils;
import org.apache.hudi.utilities.testutils.UtilitiesTestBase;

import io.confluent.kafka.schemaregistry.testutil.MockSchemaRegistry;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.params.provider.Arguments.arguments;
import static org.mockito.Mockito.mock;

public abstract class TestAbstractDebeziumSource extends UtilitiesTestBase {

  // last column of the "Value" record in the schemas of the subclasses, and the column the evolved schema adds after it
  private static final String LAST_VALUE_COLUMN = "{\"default\": null,\"name\": \"public\",\"type\": [\"null\",\"boolean\"]}";
  private static final String ADDED_COLUMN = "added_column";

  private final String testTopicName = "hoodie_test_" + UUID.randomUUID();

  private final HoodieIngestionMetrics metrics = mock(HoodieIngestionMetrics.class);
  private static KafkaTestUtils testUtils;

  @BeforeAll
  public static void initClass() throws Exception {
    UtilitiesTestBase.initTestServices();
    testUtils = new KafkaTestUtils();
    testUtils.setup();
  }

  @AfterAll
  public static void cleanupClass() throws IOException {
    UtilitiesTestBase.cleanUpUtilitiesTestServices();
    testUtils.teardown();
  }

  @AfterEach
  void cleanupTopics() {
    testUtils.deleteTopics();
  }

  private TypedProperties createPropsForJsonSource() {
    TypedProperties props = new TypedProperties();
    props.setProperty("hoodie.streamer.source.kafka.topic", testTopicName);
    props.setProperty("bootstrap.servers", testUtils.brokerAddress());
    props.setProperty("auto.offset.reset", "earliest");
    props.setProperty(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
    props.setProperty("hoodie.streamer.schemaprovider.registry.url", "localhost");
    props.setProperty("hoodie.streamer.source.kafka.value.deserializer.class", StringDeserializer.class.getName());
    props.setProperty(ConsumerConfig.GROUP_ID_CONFIG, UUID.randomUUID().toString());

    return props;
  }

  protected abstract String getIndexName();

  protected abstract String getSourceClass();

  protected abstract String getSchema();

  protected abstract GenericRecord generateMetaFields(GenericRecord record);

  protected abstract void validateMetaFields(Dataset<Row> records);

  @ParameterizedTest
  @MethodSource("testArguments")
  public void testDebeziumEvents(Operation operation) throws Exception {

    String sourceClass = getSourceClass();

    // topic setup.
    testUtils.createTopic(testTopicName, 2);
    TypedProperties props = createPropsForJsonSource();

    SchemaProvider schemaProvider = new MockSchemaRegistryProvider(props, jsc, this);
    SourceFormatAdapter debeziumSource = new SourceFormatAdapter(UtilHelpers.createSource(sourceClass, props, jsc, sparkSession, metrics, new DefaultStreamContext(schemaProvider, Option.empty())));

    testUtils.sendMessages(testTopicName, new String[] {generateDebeziumEvent(operation).toString()});

    InputBatch<Dataset<Row>> fetch = debeziumSource.fetchNewDataInRowFormat(Option.empty(), 10);
    assertEquals(1, fetch.getBatch().get().count());

    // Ensure the before fields are picked for DELETE CDC Events,
    // and after fields are picked for INSERT and UPDATE CDC Events.
    final String fieldPrefix = (operation.equals(Operation.DELETE)) ? "before_" : "after_";
    assertTrue(fetch.getBatch().get().select("type").collectAsList().stream()
        .allMatch(r -> r.getString(0).startsWith(fieldPrefix)));
    assertTrue(fetch.getBatch().get().select("type").collectAsList().stream()
        .allMatch(r -> r.getString(0).startsWith(fieldPrefix)));

    // Validate DB specific meta fields
    validateMetaFields(fetch.getBatch().get());
  }

  @Test
  public void testDatasetRowSchemaWithoutData() throws Exception {
    String sourceClass = getSourceClass();

    // topic setup without message
    testUtils.createTopic(testTopicName, 2);
    TypedProperties props = createPropsForJsonSource();

    SchemaProvider schemaProvider = new MockSchemaRegistryProvider(props, jsc, this);
    SourceFormatAdapter debeziumSource = new SourceFormatAdapter(UtilHelpers.createSource(sourceClass, props, jsc, sparkSession, metrics, new DefaultStreamContext(schemaProvider, Option.empty())));
    InputBatch<Dataset<Row>> fetch = debeziumSource.fetchNewDataInRowFormat(Option.empty(), 10);
    Dataset<Row> result = fetch.getBatch().get();

    assertEquals(result.count(), 0);
    assertTrue(result.columns().length > 0);
  }

  /**
   * The Avro deserializer returns every event in the shape of the schema it was written with, while the source
   * converts the whole batch to rows with the single schema it fetches from the registry. Once a column is added to
   * the upstream table, a batch holds events written before and after the change: both have to be read correctly,
   * with the events written before the change taking the default of the added column.
   */
  @Test
  public void testAvroEventsWrittenBeforeAndAfterSchemaChange() throws Exception {
    // a scope of its own keeps this test's registrations out of the registry shared by the other mock:// tests
    final String registryUrl = "mock://" + testTopicName;
    final String evolvedSchema = getSchema().replace(LAST_VALUE_COLUMN,
        LAST_VALUE_COLUMN + ",{\"default\": null,\"name\": \"" + ADDED_COLUMN + "\",\"type\": [\"null\",\"string\"]}");
    assertNotEquals(getSchema(), evolvedSchema);

    try {
      testUtils.createTopic(testTopicName, 1);
      TypedProperties props = createPropsForJsonSource();
      props.setProperty("hoodie.streamer.source.kafka.value.deserializer.class", KafkaAvroDeserializer.class.getName());
      props.setProperty("schema.registry.url", registryUrl);

      // the registry serves the evolved schema as soon as the first event after the schema change is produced
      SchemaProvider schemaProvider = new MockSchemaRegistryProvider(props, jsc, evolvedSchema);
      SourceFormatAdapter debeziumSource = new SourceFormatAdapter(
          UtilHelpers.createSource(getSourceClass(), props, jsc, sparkSession, metrics, new DefaultStreamContext(schemaProvider, Option.empty())));

      sendAvroDebeziumEvents(registryUrl, getSchema(), "1", "2");
      sendAvroDebeziumEvents(registryUrl, evolvedSchema, "3");

      Dataset<Row> fetched = debeziumSource.fetchNewDataInRowFormat(Option.empty(), 10).getBatch().get();
      List<Row> rows = fetched.select("id", "type", ADDED_COLUMN).orderBy("id").collectAsList();
      assertEquals(3, rows.size());
      for (int i = 0; i < rows.size(); i++) {
        assertEquals(String.valueOf(i + 1), rows.get(i).getString(0));
        assertEquals("after_type", rows.get(i).getString(1));
      }
      assertNull(rows.get(0).get(2));
      assertNull(rows.get(1).get(2));
      assertEquals("added_3", rows.get(2).getString(2));
      validateMetaFields(fetched);
    } finally {
      MockSchemaRegistry.dropScope(testTopicName);
    }
  }

  private void sendAvroDebeziumEvents(String registryUrl, String schemaStr, String... ids) {
    Properties config = new Properties();
    config.put("bootstrap.servers", testUtils.brokerAddress());
    config.put("key.serializer", StringSerializer.class.getName());
    config.put("value.serializer", KafkaAvroSerializer.class.getName());
    config.put("schema.registry.url", registryUrl);
    config.put("auto.register.schemas", "true");
    try (Producer<String, GenericRecord> producer = new KafkaProducer<>(config)) {
      for (String id : ids) {
        producer.send(new ProducerRecord<>(testTopicName, id, generateAvroInsertEvent(schemaStr, id)));
      }
    }
  }

  private GenericRecord generateAvroInsertEvent(String schemaStr, String id) {
    Schema schema = new Schema.Parser().parse(schemaStr);
    GenericRecord rec = new GenericData.Record(schema);
    rec.put(DebeziumConstants.INCOMING_OP_FIELD, Operation.INSERT.op);
    rec.put(DebeziumConstants.INCOMING_TS_MS_FIELD, 100L);

    Schema.Field afterField = schema.getField(DebeziumConstants.INCOMING_AFTER_FIELD);
    Schema afterSchema = afterField.schema().getTypes().get(afterField.schema().getIndexNamed(getIndexName().concat(".ghschema.gharchive.Value")));
    GenericRecord afterRecord = new GenericData.Record(afterSchema);
    afterRecord.put("id", id);
    afterRecord.put("date", "1/1/2021");
    afterRecord.put("type", "after_type");
    afterRecord.put("payload", "after_payload");
    afterRecord.put("timestamp", 3000L);
    if (afterSchema.getField(ADDED_COLUMN) != null) {
      afterRecord.put(ADDED_COLUMN, "added_" + id);
    }
    rec.put(DebeziumConstants.INCOMING_AFTER_FIELD, afterRecord);

    return generateMetaFields(rec);
  }

  private GenericRecord generateDebeziumEvent(Operation op) {
    Schema schema = new Schema.Parser().parse(getSchema());
    String indexName = getIndexName().concat(".ghschema.gharchive.Value");
    GenericRecord rec = new GenericData.Record(schema);
    rec.put(DebeziumConstants.INCOMING_OP_FIELD, op.op);
    rec.put(DebeziumConstants.INCOMING_TS_MS_FIELD, 100L);

    // Before
    Schema.Field beforeField = schema.getField(DebeziumConstants.INCOMING_BEFORE_FIELD);
    Schema beforeSchema = beforeField.schema().getTypes().get(beforeField.schema().getIndexNamed(indexName));
    GenericRecord beforeRecord = new GenericData.Record(beforeSchema);

    beforeRecord.put("id", 1);
    beforeRecord.put("date", "1/1/2020");
    beforeRecord.put("type", "before_type");
    beforeRecord.put("payload", "before_payload");
    beforeRecord.put("timestamp", 1000L);
    rec.put(DebeziumConstants.INCOMING_BEFORE_FIELD, beforeRecord);

    // After
    Schema.Field afterField = schema.getField(DebeziumConstants.INCOMING_AFTER_FIELD);
    Schema afterSchema = afterField.schema().getTypes().get(afterField.schema().getIndexNamed(indexName));
    GenericRecord afterRecord = new GenericData.Record(afterSchema);

    afterRecord.put("id", 1);
    afterRecord.put("date", "1/1/2021");
    afterRecord.put("type", "after_type");
    afterRecord.put("payload", "after_payload");
    afterRecord.put("timestamp", 3000L);
    rec.put(DebeziumConstants.INCOMING_AFTER_FIELD, afterRecord);

    return generateMetaFields(rec);
  }

  private static class MockSchemaRegistryProvider extends SchemaRegistryProvider {

    private final String schema;

    public MockSchemaRegistryProvider(TypedProperties props, JavaSparkContext jssc, TestAbstractDebeziumSource source) {
      this(props, jssc, source.getSchema());
    }

    public MockSchemaRegistryProvider(TypedProperties props, JavaSparkContext jssc, String schema) {
      super(props, jssc);
      this.schema = schema;
    }

    @Override
    public String fetchSchemaFromRegistry(String registryUrl) {
      return schema;
    }
  }

  private static Stream<Arguments> testArguments() {
    return Stream.of(
        arguments(Operation.INSERT),
        arguments(Operation.UPDATE),
        arguments(Operation.DELETE)
    );
  }

  private enum Operation {
    INSERT("c"),
    UPDATE("u"),
    DELETE("d");

    public final String op;

    Operation(String op) {
      this.op = op;
    }
  }
}

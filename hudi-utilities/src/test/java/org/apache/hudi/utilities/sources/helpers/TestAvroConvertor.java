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

package org.apache.hudi.utilities.sources.helpers;

import org.apache.hudi.common.schema.internal.HoodieSchemaException;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Tests {@link AvroConvertor#resolveToSchema}.
 */
public class TestAvroConvertor {

  private static final String COLUMNS =
      "{\"name\":\"id\",\"type\":\"long\"},"
          + "{\"name\":\"name\",\"type\":\"string\"},"
          + "{\"name\":\"quantity\",\"type\":[\"null\",\"int\"],\"default\":null}";

  private static final String COLUMNS_WITH_ADDED = COLUMNS + ","
      + "{\"name\":\"added_nullable\",\"type\":[\"null\",\"int\"],\"default\":null},"
      + "{\"name\":\"added_string\",\"type\":\"string\",\"default\":\"none\"},"
      + "{\"name\":\"added_decimal\",\"type\":{\"type\":\"bytes\",\"logicalType\":\"decimal\",\"precision\":10,\"scale\":2},\"default\":\"\\u0000\"}";

  // "name" dropped: "quantity" moves one position to the left
  private static final String COLUMNS_WITH_DROPPED =
      "{\"name\":\"id\",\"type\":\"long\"},"
          + "{\"name\":\"quantity\",\"type\":[\"null\",\"int\"],\"default\":null}";

  private static final String COLUMNS_WITH_ADDED_REQUIRED = COLUMNS + ",{\"name\":\"added_required\",\"type\":\"int\"}";

  private static String schema(String columns) {
    return "{\"type\":\"record\",\"name\":\"Envelope\",\"namespace\":\"test\",\"fields\":["
        + "{\"name\":\"after\",\"type\":[\"null\",{\"type\":\"record\",\"name\":\"Value\",\"fields\":[" + columns + "]}],\"default\":null},"
        + "{\"name\":\"op\",\"type\":\"string\"}]}";
  }

  private static GenericRecord record(String schemaStr) {
    Schema schema = new Schema.Parser().parse(schemaStr);
    GenericRecord after = new GenericData.Record(schema.getField("after").schema().getTypes().get(1));
    after.put("id", 7L);
    after.put("name", "seven");
    after.put("quantity", 70);
    GenericRecord record = new GenericData.Record(schema);
    record.put("after", after);
    record.put("op", "c");
    return record;
  }

  @Test
  public void testResolveRecordWrittenBeforeColumnsWereAdded() {
    AvroConvertor convertor = new AvroConvertor(schema(COLUMNS_WITH_ADDED));

    GenericRecord resolved = convertor.resolveToSchema(record(schema(COLUMNS)));

    assertEquals(new Schema.Parser().parse(schema(COLUMNS_WITH_ADDED)), resolved.getSchema());
    assertEquals("c", resolved.get("op").toString());
    GenericRecord after = (GenericRecord) resolved.get("after");
    assertEquals(7L, after.get("id"));
    assertEquals("seven", after.get("name").toString());
    assertEquals(70, after.get("quantity"));
    // the added columns take their defaults, in the types Avro decodes them to
    assertNull(after.get("added_nullable"));
    assertEquals("none", after.get("added_string").toString());
    assertEquals(ByteBuffer.wrap(new byte[] {0}), after.get("added_decimal"));
  }

  @Test
  public void testResolveMatchesColumnsByNameWhenColumnWasDropped() {
    AvroConvertor convertor = new AvroConvertor(schema(COLUMNS_WITH_DROPPED));

    GenericRecord after = (GenericRecord) convertor.resolveToSchema(record(schema(COLUMNS))).get("after");

    assertEquals(2, after.getSchema().getFields().size());
    assertEquals(7L, after.get("id"));
    assertEquals(70, after.get("quantity"));
  }

  @Test
  public void testResolveReturnsRecordOfSameSchemaAsIs() {
    AvroConvertor convertor = new AvroConvertor(schema(COLUMNS));
    // a different Schema instance with the same definition, as a deserializer hands over
    GenericRecord record = record(schema(COLUMNS));

    assertSame(record, convertor.resolveToSchema(record));
    assertNull(convertor.resolveToSchema(null));
  }

  @Test
  public void testResolveFailsWhenAddedColumnHasNoDefault() {
    AvroConvertor convertor = new AvroConvertor(schema(COLUMNS_WITH_ADDED_REQUIRED));

    assertThrows(HoodieSchemaException.class, () -> convertor.resolveToSchema(record(schema(COLUMNS))));
  }
}

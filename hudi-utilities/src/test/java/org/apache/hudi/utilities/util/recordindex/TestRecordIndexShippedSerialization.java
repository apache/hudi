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

package org.apache.hudi.utilities.util.recordindex;

import org.apache.hudi.common.model.FileSlice;
import org.apache.hudi.common.model.HoodieBaseFile;
import org.apache.hudi.common.model.HoodieLogFile;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.utilities.util.JavaSerializedPayload;

import org.apache.spark.SparkConf;
import org.apache.spark.serializer.KryoSerializer;
import org.apache.spark.serializer.SerializerInstance;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;

import scala.reflect.ClassTag$;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * What the record index dimension ships between tasks and the driver must survive Kryo without
 * {@code HoodieSparkKryoRegistrar}, which the dataplane jobs do not configure.
 */
class TestRecordIndexShippedSerialization {

  private static final SerializerInstance BARE_KRYO = new KryoSerializer(new SparkConf(false)).newInstance();

  @Test
  void rowsOfBothSidesSurviveBareKryo() {
    RecordIndexRow rli = RecordIndexRow.rli("p1", "key-1", "p1", "file-1", true);
    RecordIndexRow data = RecordIndexRow.data("p1", "key-1", "p1", "file-1");
    RecordIndexRow readRli = (RecordIndexRow) roundTrip(rli);
    RecordIndexRow readData = (RecordIndexRow) roundTrip(data);
    assertEquals(rli, readRli);
    assertEquals(data, readData);
    assertTrue(readData.isData());
    assertTrue(RecordIndexRow.ORDER.compare(readData, readRli) < 0);
  }

  @Test
  void tallyWithSamplesSurvivesInsideThePayload() {
    RecordIndexTally tally = new RecordIndexTally(2);
    tally.record(RecordIndexVerdict.MATCH, null);
    tally.record(RecordIndexVerdict.DUPLICATE_KEY, "sample");
    @SuppressWarnings("unchecked")
    RecordIndexTally read = ((JavaSerializedPayload<RecordIndexTally>) roundTrip(new JavaSerializedPayload<>(tally))).get();
    assertEquals(1, read.count(RecordIndexVerdict.MATCH));
    assertEquals(1, read.count(RecordIndexVerdict.DUPLICATE_KEY));
    assertEquals("sample", read.samples(RecordIndexVerdict.DUPLICATE_KEY).get(0));
  }

  @Test
  void fileSliceWithLogFilesSurvivesInsideThePayload() {
    FileSlice slice = new FileSlice("2016/03/15", "001", "file-1");
    slice.setBaseFile(new HoodieBaseFile("file:/tmp/t/2016/03/15/file-1_1-0-1_001.parquet"));
    slice.addLogFile(new HoodieLogFile("file:/tmp/t/2016/03/15/.file-1_001.log.1_1-0-1"));
    slice.addLogFile(new HoodieLogFile("file:/tmp/t/2016/03/15/.file-1_001.log.2_1-0-1"));
    @SuppressWarnings("unchecked")
    Pair<String, FileSlice> read = ((JavaSerializedPayload<Pair<String, FileSlice>>) roundTrip(
        new JavaSerializedPayload<>(Pair.of("2016/03/15", slice)))).get();
    assertEquals("2016/03/15", read.getLeft());
    assertEquals(slice.getFileId(), read.getRight().getFileId());
    assertTrue(read.getRight().getBaseFile().isPresent());
    assertEquals(2, read.getRight().getLogFiles().count());
  }

  private static Object roundTrip(Object value) {
    ByteBuffer encoded = BARE_KRYO.serialize(value, ClassTag$.MODULE$.apply(Object.class));
    return BARE_KRYO.deserialize(encoded, ClassTag$.MODULE$.apply(Object.class));
  }
}

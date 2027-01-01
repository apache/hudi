/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hudi.util;

import org.apache.hudi.common.model.HoodieCommitMetadata;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.table.timeline.TimelineUtils;
import org.apache.hudi.exception.HoodieException;

import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Tests for {@link KafkaOffsetParseUtils}.
 */
public class TestKafkaOffsetParseUtils {

  @Test
  public void testExtractKafkaOffsetMetadata() throws Exception {
    HoodieInstant mockInstant = mock(HoodieInstant.class);
    HoodieTimeline mockTimeline = mock(HoodieTimeline.class);
    HoodieCommitMetadata mockCommitMetadata = mock(HoodieCommitMetadata.class);

    Map<String, String> extraMetadata = new HashMap<>();
    extraMetadata.put(KafkaOffsetParseUtils.HOODIE_METADATA_KEY, "kafka_metadata%3Atopic%3A0:100;kafka_metadata%3Atopic%3A1:200");

    when(mockCommitMetadata.getExtraMetadata()).thenReturn(extraMetadata);

    try (MockedStatic<TimelineUtils> mockedTimelineUtils = Mockito.mockStatic(TimelineUtils.class)) {
      mockedTimelineUtils.when(() -> TimelineUtils.getCommitMetadata(any(HoodieInstant.class), any(HoodieTimeline.class)))
          .thenReturn(mockCommitMetadata);

      String result = KafkaOffsetParseUtils.extractKafkaOffsetMetadata(mockInstant, mockTimeline);
      assertEquals("kafka_metadata%3Atopic%3A0:100;kafka_metadata%3Atopic%3A1:200", result);
    }
  }

  @Test
  public void testExtractKafkaOffsetMetadataNotFound() throws Exception {
    HoodieInstant mockInstant = mock(HoodieInstant.class);
    HoodieTimeline mockTimeline = mock(HoodieTimeline.class);
    HoodieCommitMetadata mockCommitMetadata = mock(HoodieCommitMetadata.class);

    Map<String, String> extraMetadata = new HashMap<>();

    when(mockCommitMetadata.getExtraMetadata()).thenReturn(extraMetadata);

    try (MockedStatic<TimelineUtils> mockedTimelineUtils = Mockito.mockStatic(TimelineUtils.class)) {
      mockedTimelineUtils.when(() -> TimelineUtils.getCommitMetadata(any(HoodieInstant.class), any(HoodieTimeline.class)))
          .thenReturn(mockCommitMetadata);

      String result = KafkaOffsetParseUtils.extractKafkaOffsetMetadata(mockInstant, mockTimeline);
      assertNull(result);
    }
  }

  @Test
  public void testParseKafkaOffsetsValidInput() {
    String kafkaOffsetString = "kafka_metadata%3Atopic%3A0:100;kafka_metadata%3Atopic%3A1:200;kafka_metadata%3Atopic%3A2:300";

    Map<Integer, Long> result = KafkaOffsetParseUtils.parseKafkaOffsets(kafkaOffsetString);

    assertEquals(3, result.size());
    assertEquals(100L, result.get(0));
    assertEquals(200L, result.get(1));
    assertEquals(300L, result.get(2));
  }

  @Test
  public void testParseKafkaOffsetsEmptyString() {
    Map<Integer, Long> result = KafkaOffsetParseUtils.parseKafkaOffsets("");
    assertTrue(result.isEmpty());
    assertTrue(KafkaOffsetParseUtils.parseKafkaOffsets("  ").isEmpty());
  }

  @Test
  public void testParseKafkaOffsetsNullString() {
    Map<Integer, Long> result = KafkaOffsetParseUtils.parseKafkaOffsets(null);
    assertTrue(result.isEmpty());
  }

  @Test
  public void testParseKafkaOffsetsWithClusterMetadata() {
    String kafkaOffsetString = "kafka_metadata%3Atopic%3A0:100;kafka_cluster%3Atopicname%3Aclustername;kafka_metadata%3Atopic%3A1:200";

    Map<Integer, Long> result = KafkaOffsetParseUtils.parseKafkaOffsets(kafkaOffsetString);

    assertEquals(2, result.size());
    assertEquals(100L, result.get(0));
    assertEquals(200L, result.get(1));
  }

  @Test
  public void testParseKafkaOffsetsWithClusterMarkerInTopic() {
    String checkpoint = "kafka_metadata%3Aorders_kafka_cluster_eu%3A0:100;"
        + "kafka_metadata%3Aorders_kafka_cluster_eu%3A1:200;"
        + "kafka_metadata%3Akafka_cluster%3Aorders_kafka_cluster_eu%3A:cluster-1";

    Map<Integer, Long> result = KafkaOffsetParseUtils.parseKafkaOffsets(checkpoint);

    assertEquals(2, result.size());
    assertEquals(100L, result.get(0));
    assertEquals(200L, result.get(1));
  }

  @Test
  public void testParseKafkaOffsetsMalformedEntry() {
    String kafkaOffsetString = "kafka_metadata%3Atopic%3A0:100;invalidentry;kafka_metadata%3Atopic%3A1:200";

    Map<Integer, Long> result = KafkaOffsetParseUtils.parseKafkaOffsets(kafkaOffsetString);

    assertEquals(2, result.size());
    assertEquals(100L, result.get(0));
    assertEquals(200L, result.get(1));
  }

  @Test
  public void testParseKafkaOffsetsInvalidNumber() {
    String kafkaOffsetString = "kafka_metadata%3Atopic%3A0:100;kafka_metadata%3Atopic%3A1:notanumber;kafka_metadata%3Atopic%3A2:300";

    Map<Integer, Long> result = KafkaOffsetParseUtils.parseKafkaOffsets(kafkaOffsetString);

    assertEquals(2, result.size());
    assertEquals(100L, result.get(0));
    assertEquals(300L, result.get(2));
  }

  @Test
  public void testCalculateKafkaOffsetDifference() throws Exception {
    HoodieInstant currentInstant = mock(HoodieInstant.class);
    HoodieInstant previousInstant = mock(HoodieInstant.class);
    HoodieTimeline mockTimeline = mock(HoodieTimeline.class);
    HoodieCommitMetadata currentMetadata = mock(HoodieCommitMetadata.class);
    HoodieCommitMetadata previousMetadata = mock(HoodieCommitMetadata.class);

    when(currentInstant.requestedTime()).thenReturn("20250828120000");
    when(previousInstant.requestedTime()).thenReturn("20250828110000");

    Map<String, String> currentExtraMetadata = new HashMap<>();
    currentExtraMetadata.put(KafkaOffsetParseUtils.HOODIE_METADATA_KEY, "kafka_metadata%3Atopic%3A0:150;kafka_metadata%3Atopic%3A1:250;kafka_metadata%3Atopic%3A2:350");

    Map<String, String> previousExtraMetadata = new HashMap<>();
    previousExtraMetadata.put(KafkaOffsetParseUtils.HOODIE_METADATA_KEY, "kafka_metadata%3Atopic%3A0:100;kafka_metadata%3Atopic%3A1:200;kafka_metadata%3Atopic%3A2:300");

    when(currentMetadata.getExtraMetadata()).thenReturn(currentExtraMetadata);
    when(previousMetadata.getExtraMetadata()).thenReturn(previousExtraMetadata);

    try (MockedStatic<TimelineUtils> mockedTimelineUtils = Mockito.mockStatic(TimelineUtils.class)) {
      mockedTimelineUtils.when(() -> TimelineUtils.getCommitMetadata(currentInstant, mockTimeline))
          .thenReturn(currentMetadata);
      mockedTimelineUtils.when(() -> TimelineUtils.getCommitMetadata(previousInstant, mockTimeline))
          .thenReturn(previousMetadata);

      long result = KafkaOffsetParseUtils.calculateKafkaOffsetDifference(currentInstant, previousInstant, mockTimeline);

      // (150-100) + (250-200) + (350-300) = 50 + 50 + 50 = 150
      assertEquals(150L, result);
    }
  }

  @Test
  public void testCalculateKafkaOffsetDifferenceWithNewPartition() throws Exception {
    HoodieInstant currentInstant = mock(HoodieInstant.class);
    HoodieInstant previousInstant = mock(HoodieInstant.class);
    HoodieTimeline mockTimeline = mock(HoodieTimeline.class);
    HoodieCommitMetadata currentMetadata = mock(HoodieCommitMetadata.class);
    HoodieCommitMetadata previousMetadata = mock(HoodieCommitMetadata.class);

    when(currentInstant.requestedTime()).thenReturn("20250828120000");
    when(previousInstant.requestedTime()).thenReturn("20250828110000");

    Map<String, String> currentExtraMetadata = new HashMap<>();
    currentExtraMetadata.put(KafkaOffsetParseUtils.HOODIE_METADATA_KEY, "kafka_metadata%3Atopic%3A0:150;kafka_metadata%3Atopic%3A1:250;kafka_metadata%3Atopic%3A2:100");

    Map<String, String> previousExtraMetadata = new HashMap<>();
    previousExtraMetadata.put(KafkaOffsetParseUtils.HOODIE_METADATA_KEY, "kafka_metadata%3Atopic%3A0:100;kafka_metadata%3Atopic%3A1:200");

    when(currentMetadata.getExtraMetadata()).thenReturn(currentExtraMetadata);
    when(previousMetadata.getExtraMetadata()).thenReturn(previousExtraMetadata);

    try (MockedStatic<TimelineUtils> mockedTimelineUtils = Mockito.mockStatic(TimelineUtils.class)) {
      mockedTimelineUtils.when(() -> TimelineUtils.getCommitMetadata(currentInstant, mockTimeline))
          .thenReturn(currentMetadata);
      mockedTimelineUtils.when(() -> TimelineUtils.getCommitMetadata(previousInstant, mockTimeline))
          .thenReturn(previousMetadata);

      long result = KafkaOffsetParseUtils.calculateKafkaOffsetDifference(currentInstant, previousInstant, mockTimeline);

      // (150-100) + (250-200) + (100-0) = 50 + 50 + 100 = 200
      assertEquals(200L, result);
    }
  }

  @Test
  public void testCalculateKafkaOffsetDifferenceNullInstants() {
    assertThrows(IllegalArgumentException.class, () ->
        KafkaOffsetParseUtils.calculateKafkaOffsetDifference(null, null, null));
  }

  @Test
  public void testCalculateKafkaOffsetDifferenceNoMetadata() throws Exception {
    HoodieInstant currentInstant = mock(HoodieInstant.class);
    HoodieInstant previousInstant = mock(HoodieInstant.class);
    HoodieTimeline mockTimeline = mock(HoodieTimeline.class);
    HoodieCommitMetadata currentMetadata = mock(HoodieCommitMetadata.class);
    HoodieCommitMetadata previousMetadata = mock(HoodieCommitMetadata.class);

    when(currentInstant.requestedTime()).thenReturn("20250828120000");
    when(previousInstant.requestedTime()).thenReturn("20250828110000");

    Map<String, String> currentExtraMetadata = new HashMap<>();
    Map<String, String> previousExtraMetadata = new HashMap<>();

    when(currentMetadata.getExtraMetadata()).thenReturn(currentExtraMetadata);
    when(previousMetadata.getExtraMetadata()).thenReturn(previousExtraMetadata);

    try (MockedStatic<TimelineUtils> mockedTimelineUtils = Mockito.mockStatic(TimelineUtils.class)) {
      mockedTimelineUtils.when(() -> TimelineUtils.getCommitMetadata(currentInstant, mockTimeline))
          .thenReturn(currentMetadata);
      mockedTimelineUtils.when(() -> TimelineUtils.getCommitMetadata(previousInstant, mockTimeline))
          .thenReturn(previousMetadata);

      assertThrows(HoodieException.class, () ->
          KafkaOffsetParseUtils.calculateKafkaOffsetDifference(currentInstant, previousInstant, mockTimeline));
    }
  }

  @Test
  public void testCalculateKafkaOffsetDifferenceEmptyOffsets() throws Exception {
    HoodieInstant currentInstant = mock(HoodieInstant.class);
    HoodieInstant previousInstant = mock(HoodieInstant.class);
    HoodieTimeline mockTimeline = mock(HoodieTimeline.class);
    HoodieCommitMetadata currentMetadata = mock(HoodieCommitMetadata.class);
    HoodieCommitMetadata previousMetadata = mock(HoodieCommitMetadata.class);

    when(currentInstant.requestedTime()).thenReturn("20250828120000");
    when(previousInstant.requestedTime()).thenReturn("20250828110000");

    Map<String, String> currentExtraMetadata = new HashMap<>();
    currentExtraMetadata.put(KafkaOffsetParseUtils.HOODIE_METADATA_KEY, "");

    Map<String, String> previousExtraMetadata = new HashMap<>();
    previousExtraMetadata.put(KafkaOffsetParseUtils.HOODIE_METADATA_KEY, "");

    when(currentMetadata.getExtraMetadata()).thenReturn(currentExtraMetadata);
    when(previousMetadata.getExtraMetadata()).thenReturn(previousExtraMetadata);

    try (MockedStatic<TimelineUtils> mockedTimelineUtils = Mockito.mockStatic(TimelineUtils.class)) {
      mockedTimelineUtils.when(() -> TimelineUtils.getCommitMetadata(currentInstant, mockTimeline))
          .thenReturn(currentMetadata);
      mockedTimelineUtils.when(() -> TimelineUtils.getCommitMetadata(previousInstant, mockTimeline))
          .thenReturn(previousMetadata);

      assertThrows(HoodieException.class, () ->
          KafkaOffsetParseUtils.calculateKafkaOffsetDifference(currentInstant, previousInstant, mockTimeline));
    }
  }
}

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
import org.apache.hudi.common.util.Option;
import org.apache.hudi.config.HoodieCleanConfig;
import org.apache.hudi.utilities.HoodieMetadataTableValidator;
import org.apache.hudi.utilities.util.ExecutorReads;
import org.apache.hudi.utilities.util.Inconclusive;
import org.apache.hudi.utilities.util.InconclusiveCause;
import org.apache.hudi.utilities.util.ValidationMode;

import org.apache.spark.util.LongAccumulator;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** How missing pinned files are classified from the check of which slices are still listed. */
class TestRecordIndexMissingFileClassification {

  private final ExecutorReads.BoundedSamples samples = new ExecutorReads.BoundedSamples(ExecutorReads.ReadFailures.MAX_SAMPLES);
  private final ExecutorReads.ReadFailures failures = new ExecutorReads.ReadFailures(new LongAccumulator(), samples);
  private final List<RecordIndexDimension.MissingSlice> missing = Collections.singletonList(
      new RecordIndexDimension.MissingSlice(false, new FileSlice("p1", "001", "fg-1")));
  private RecordIndexRunSettings settings;

  @BeforeEach
  void setUp() {
    HoodieMetadataTableValidator.Config cfg = new HoodieMetadataTableValidator.Config();
    cfg.basePath = "file:/tmp/table";
    Properties props = new Properties();
    props.setProperty(HoodieCleanConfig.CLEANER_COMMITS_RETAINED.key(), "10");
    settings = RecordIndexRunSettings.from(cfg, ValidationMode.FAIL_FAST, props, Option.empty(), "run");
    failures.record("data file slice", new IOException("gone.parquet"));
  }

  @Test
  void aFailedListingCheckIsNotReportedAsRetention() {
    Inconclusive inconclusive = RecordIndexDimension.classifyMissingFiles(settings, failures, missing, 5L, () -> {
      throw new IOException("timeline unreadable");
    });
    assertEquals(InconclusiveCause.RLI_PINNED_FILE_MISSING, inconclusive.getCause());
    String reason = inconclusive.getReason();
    assertTrue(reason.contains("could not classify why"), reason);
    assertTrue(reason.contains("timeline unreadable"), reason);
    assertTrue(reason.contains("data file slice p1/fg-1@001"), reason);
    assertFalse(reason.contains("retry"), reason);
    assertFalse(reason.contains("retention"), reason);
  }

  @Test
  void noLongerListedIsRetention() {
    Inconclusive inconclusive = RecordIndexDimension.classifyMissingFiles(settings, failures, missing, 5L,
        Collections::emptyList);
    assertEquals(InconclusiveCause.RLI_PINNED_FILE_MISSING, inconclusive.getCause());
    assertTrue(inconclusive.getReason().contains("outlasted cleaner retention; retry"), inconclusive.getReason());
  }

  @Test
  void stillListedIsLostStorage() {
    Inconclusive inconclusive = RecordIndexDimension.classifyMissingFiles(settings, failures, missing, 5L, () -> missing);
    assertEquals(InconclusiveCause.RLI_LISTED_FILE_MISSING, inconclusive.getCause());
    assertTrue(inconclusive.getReason().contains("still listed: [data file slice p1/fg-1@001]"), inconclusive.getReason());
  }
}

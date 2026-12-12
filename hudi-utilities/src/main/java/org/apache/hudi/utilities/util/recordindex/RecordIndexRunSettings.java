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

import org.apache.hudi.common.util.Option;
import org.apache.hudi.utilities.HoodieMetadataTableValidator;
import org.apache.hudi.utilities.util.ValidationMode;

import java.util.Properties;

/**
 * What one run of the record index dimension is asked to do, read from the validator's config in
 * {@link #from} and nowhere else.
 */
public final class RecordIndexRunSettings {

  private final ValidationMode mode;
  private final String basePath;
  private final Properties props;
  private final int readParallelism;
  private final long rowsPerTask;
  private final int sampleLimit;
  private final Option<String> reportDir;
  private final String runId;

  private RecordIndexRunSettings(ValidationMode mode, String basePath, Properties props, int readParallelism,
                                 long rowsPerTask, int sampleLimit, Option<String> reportDir, String runId) {
    this.mode = mode;
    this.basePath = basePath;
    this.props = props;
    this.readParallelism = readParallelism;
    this.rowsPerTask = rowsPerTask;
    this.sampleLimit = sampleLimit;
    this.reportDir = reportDir;
    this.runId = runId;
  }

  /**
   * @param props     the validator's {@code --props}/{@code --hoodie-conf} overrides
   * @param reportDir where exhaustive mode writes; empty in fail-fast mode
   * @param runId     the id the run's reports are written under
   */
  public static RecordIndexRunSettings from(HoodieMetadataTableValidator.Config cfg, ValidationMode mode,
                                            Properties props, Option<String> reportDir, String runId) {
    return new RecordIndexRunSettings(mode, cfg.basePath, props, cfg.recordIndexLocationsReadParallelism,
        cfg.recordIndexLocationsRowsPerTask, cfg.numRecordIndexErrorSamples, reportDir, runId);
  }

  public ValidationMode getMode() {
    return mode;
  }

  public String getBasePath() {
    return basePath;
  }

  public Properties getProps() {
    return props;
  }

  /** Upper bound on the tasks that read the data side. */
  public int getReadParallelism() {
    return readParallelism;
  }

  /** Target rows per matching task. */
  public long getRowsPerTask() {
    return rowsPerTask;
  }

  /** Samples kept per verdict. */
  public int getSampleLimit() {
    return sampleLimit;
  }

  public Option<String> getReportDir() {
    return reportDir;
  }

  public String getRunId() {
    return runId;
  }
}

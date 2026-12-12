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

import org.apache.hudi.common.util.HoodieStorageUtils;
import org.apache.hudi.common.util.JsonUtils;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StorageConfiguration;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.utilities.util.MismatchReportWriter;

import org.apache.spark.util.LongAccumulator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * The record index dimension's exhaustive report:
 *
 * <pre>
 * &lt;root&gt;/&lt;outputDir&gt;/&lt;timestamp&gt;/record_index/
 *     part-&lt;shuffle partition&gt;.jsonl   one finding per line, written by the matching task
 *     summary.json                     per-verdict counts, written by the driver
 *     _COMPLETE                        written last; its content is the finding count
 * </pre>
 *
 * <p>A part file is created only once its task has a finding, and always with overwrite, so a retried
 * task replaces its earlier attempt's output. As with {@link MismatchReportWriter}, a reader must
 * check {@code _COMPLETE} before trusting the directory.
 */
public final class RecordIndexReportWriter {

  private static final Logger LOG = LoggerFactory.getLogger(RecordIndexReportWriter.class);

  public static final String LEAF_DIR = "record_index";
  public static final String SUMMARY_FILE = "summary.json";

  private RecordIndexReportWriter() {
  }

  /** The report directory of one run. */
  public static String reportDir(String outputRoot, String outputDir, String runId) {
    return new StoragePath(new StoragePath(new StoragePath(outputRoot, outputDir), runId), LEAF_DIR).toString();
  }

  public static String partFileName(int partitionId) {
    return String.format("part-%05d.jsonl", partitionId);
  }

  /**
   * Writes the summary, then the marker; called once every part file is closed.
   *
   * @return the report directory
   */
  public static String complete(HoodieStorage storage, String reportDir, String tablePath, String runId, String mode,
                                RecordIndexTally tally) throws IOException {
    StoragePath dir = new StoragePath(reportDir);
    storage.createDirectory(dir);
    Map<String, Object> summary = new LinkedHashMap<>();
    summary.put("tablePath", tablePath);
    summary.put("timestamp", runId);
    summary.put("mode", mode);
    summary.put("findingCount", tally.findingCount());
    Map<String, Long> counts = new LinkedHashMap<>();
    for (RecordIndexVerdict verdict : RecordIndexVerdict.values()) {
      counts.put(verdict.name(), tally.count(verdict));
    }
    summary.put("counts", counts);
    try (OutputStream out = storage.create(new StoragePath(dir, SUMMARY_FILE), true)) {
      out.write(JsonUtils.toString(summary).getBytes(StandardCharsets.UTF_8));
      out.write('\n');
    }
    try (OutputStream marker = storage.create(new StoragePath(dir, MismatchReportWriter.COMPLETE_MARKER), true)) {
      marker.write(String.valueOf(tally.findingCount()).getBytes(StandardCharsets.UTF_8));
    }
    return reportDir;
  }

  /**
   * One matching task's part file. A write failure is counted in {@code writeFailures} and stops this
   * sink; it never fails the task, so the verdict does not depend on whether evidence could be saved.
   */
  public static final class PartSink implements RecordIndexKeyMatcher.FindingSink, Closeable {

    private final StorageConfiguration<?> storageConf;
    private final StoragePath file;
    private final LongAccumulator writeFailures;
    private OutputStream out;
    private boolean failed;

    public PartSink(StorageConfiguration<?> storageConf, String reportDir, int partitionId, LongAccumulator writeFailures) {
      this.storageConf = storageConf;
      this.file = new StoragePath(reportDir, partFileName(partitionId));
      this.writeFailures = writeFailures;
    }

    @Override
    public void accept(RecordIndexVerdict verdict, String keyScopePartition, String recordKey, String dataLocations,
                       String rliLocations) {
      if (failed) {
        return;
      }
      Map<String, String> line = new LinkedHashMap<>();
      line.put("verdict", verdict.name());
      line.put("keyScopePartition", keyScopePartition);
      line.put("key", recordKey);
      line.put("dataLocations", dataLocations);
      line.put("rliLocations", rliLocations);
      try {
        if (out == null) {
          HoodieStorage storage = HoodieStorageUtils.getStorage(file, storageConf);
          out = storage.create(file, true);
        }
        out.write(JsonUtils.toString(line).getBytes(StandardCharsets.UTF_8));
        out.write('\n');
      } catch (IOException | RuntimeException e) {
        fail(e);
      }
    }

    @Override
    public void close() {
      if (out == null) {
        return;
      }
      try {
        out.close();
      } catch (IOException e) {
        fail(e);
      }
      out = null;
    }

    private void fail(Exception e) {
      if (!failed) {
        LOG.error("Could not write record index findings to {}; the validation verdict is unaffected", file, e);
        writeFailures.add(1);
      }
      failed = true;
    }
  }
}

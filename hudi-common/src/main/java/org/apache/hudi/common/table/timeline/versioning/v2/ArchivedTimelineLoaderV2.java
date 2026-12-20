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

package org.apache.hudi.common.table.timeline.versioning.v2;

import org.apache.hudi.avro.model.HoodieLSMTimelineInstant;
import org.apache.hudi.common.model.HoodieFileFormat;
import org.apache.hudi.common.model.HoodieLSMTimelineManifest.LSMFileEntry;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.timeline.ArchivedTimelineLoader;
import org.apache.hudi.common.table.timeline.HoodieArchivedTimeline;
import org.apache.hudi.common.table.timeline.InstantComparison;
import org.apache.hudi.common.table.timeline.LSMTimeline;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.collection.ClosableIterator;
import org.apache.hudi.core.io.storage.HoodieAvroFileReader;
import org.apache.hudi.core.io.storage.HoodieIOFactory;
import org.apache.hudi.exception.HoodieIOException;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.storage.StoragePathInfo;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.generic.IndexedRecord;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.hudi.common.util.ConfigUtils.DEFAULT_HUDI_CONFIG_FOR_READER;

public class ArchivedTimelineLoaderV2 implements ArchivedTimelineLoader {

  private static final String INSTANT_TIME_ARCHIVED_META_FIELD = "instantTime";

  @Override
  public void loadInstants(HoodieTableMetaClient metaClient,
                           @Nullable HoodieArchivedTimeline.TimeRangeFilter filter,
                           HoodieArchivedTimeline.LoadMode loadMode,
                           Function<GenericRecord, Boolean> commitsFilter,
                           BiConsumer<String, GenericRecord> recordConsumer) {
    loadInstants(metaClient, filter, loadMode, commitsFilter, recordConsumer, Option.empty());
  }

  @Override
  public void loadInstants(HoodieTableMetaClient metaClient,
                           @Nullable HoodieArchivedTimeline.TimeRangeFilter filter,
                           HoodieArchivedTimeline.LoadMode loadMode,
                           Function<GenericRecord, Boolean> commitsFilter,
                           BiConsumer<String, GenericRecord> recordConsumer,
                           Option<Integer> limit) {
    try {
      boolean hasLimit = limit.isPresent() && limit.get() > 0;
      AtomicInteger loadedCount = new AtomicInteger(0);
      List<LSMFileEntry> filteredFiles = getFilteredFiles(metaClient, filter);

      // Sort files in reverse chronological order if limit is specified (newest first for limit queries)
      if (hasLimit) {
        filteredFiles.sort(Comparator.comparing((LSMFileEntry file) -> LSMTimeline.getMaxInstantTime(file.getFileName())).reversed());
      }

      Schema readSchema = LSMTimeline.getReadSchema(loadMode);
      // Use serial stream when limit is involved to guarantee order
      Stream<LSMFileEntry> fileStream = hasLimit
          ? filteredFiles.stream()
          : filteredFiles.parallelStream();
      fileStream.forEach(file -> {
        if (hasLimit && loadedCount.get() >= limit.get()) {
          return;
        }
        // Read the archived file
        try (ClosableIterator<IndexedRecord> iterator = getArchivedInstantIterator(metaClient, file, readSchema)) {
          while (iterator.hasNext() && (!hasLimit || loadedCount.get() < limit.get())) {
            GenericRecord record = (GenericRecord) iterator.next();
            String instantTime = record.get(INSTANT_TIME_ARCHIVED_META_FIELD).toString();
            if ((filter == null || filter.isInRange(instantTime))
                && commitsFilter.apply(record)) {
              recordConsumer.accept(instantTime, record);
              if (hasLimit) {
                loadedCount.incrementAndGet();
              }
            }
          }
        } catch (IOException ioException) {
          throw new HoodieIOException("Error open file reader for path: "
              + new StoragePath(metaClient.getArchivePath(), file.getFileName()));
        }
      });
    } catch (IOException e) {
      throw new HoodieIOException(
          "Could not load archived commit timeline from path " + metaClient.getArchivePath(), e);
    }
  }

  @Override
  public Option<String> loadAllInstantsFromFilesInRange(HoodieTableMetaClient metaClient, HoodieArchivedTimeline.TimeRangeFilter fileFilter, HoodieArchivedTimeline.LoadMode loadMode,
                                              BiConsumer<String, GenericRecord> recordConsumer) {
    try {
      List<LSMFileEntry> filteredFiles = getFilteredFiles(metaClient, fileFilter);
      Schema readSchema = LSMTimeline.getReadSchema(loadMode);
      return Option.fromJavaOptional(filteredFiles.parallelStream().map(file -> {
        // Read the archived file
        try (ClosableIterator<IndexedRecord> iterator = getArchivedInstantIterator(metaClient, file, readSchema)) {
          while (iterator.hasNext()) {
            GenericRecord record = (GenericRecord) iterator.next();
            String instantTime = record.get(INSTANT_TIME_ARCHIVED_META_FIELD).toString();
            recordConsumer.accept(instantTime, record);
          }
        } catch (IOException ioException) {
          throw new HoodieIOException("Error open file reader for path: "
              + new StoragePath(metaClient.getArchivePath(), file.getFileName()));
        }
        return LSMTimeline.getMinInstantTime(file.getFileName());
      }).filter(Objects::nonNull).reduce(InstantComparison::minTimestamp));
    } catch (IOException e) {
      throw new HoodieIOException(
          "Could not load archived commit timeline from path " + metaClient.getArchivePath(), e);
    }
  }

  private List<LSMFileEntry> getFilteredFiles(HoodieTableMetaClient metaClient, HoodieArchivedTimeline.TimeRangeFilter fileFilter) throws IOException {
    // List all files
    List<LSMFileEntry> files = LSMTimeline.latestSnapshotManifest(metaClient, metaClient.getArchivePath()).getFiles();
    return files.stream().filter(file -> fileFilter == null || LSMTimeline.isFileInRange(fileFilter, file.getFileName())).collect(Collectors.toList());
  }

  private ClosableIterator<IndexedRecord> getArchivedInstantIterator(HoodieTableMetaClient metaClient, LSMFileEntry file, Schema readSchema) throws IOException {
    // The manifest records each file's length, and every LSM timeline file is written with the
    // HoodieLSMTimelineInstant schema, so the reader needs neither a status lookup nor a schema read from the footer.
    StoragePathInfo pathInfo = new StoragePathInfo(
        new StoragePath(metaClient.getArchivePath(), file.getFileName()), file.getFileLen(), false, (short) 0, 0, 0);
    //TODO boundary to revisit in later pr to use HoodieSchema directly
    HoodieSchema fileSchema = HoodieSchema.fromAvroSchema(HoodieLSMTimelineInstant.getClassSchema());
    HoodieAvroFileReader reader = (HoodieAvroFileReader) HoodieIOFactory.getIOFactory(metaClient.getStorage())
        .getReaderFactory(HoodieRecord.HoodieRecordType.AVRO)
        .getFileReader(DEFAULT_HUDI_CONFIG_FOR_READER, pathInfo, HoodieFileFormat.PARQUET, Option.of(fileSchema));
    return reader.getIndexedRecordIterator(fileSchema, HoodieSchema.fromAvroSchema(readSchema));
  }
}

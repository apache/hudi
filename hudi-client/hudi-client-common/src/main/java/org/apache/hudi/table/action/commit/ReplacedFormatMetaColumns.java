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

import org.apache.hudi.common.BaseFileColumnResolver;
import org.apache.hudi.common.FormatMetaColumn;
import org.apache.hudi.common.data.HoodieData;
import org.apache.hudi.common.data.HoodiePairData;
import org.apache.hudi.common.model.HoodieBaseFile;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieRecordLocation;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.schema.HoodieSchemaUtils;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.collection.ClosableIterator;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.core.io.storage.HoodieAvroFileReader;
import org.apache.hudi.core.io.storage.HoodieIOFactory;
import org.apache.hudi.exception.HoodieIOException;
import org.apache.hudi.exception.HoodieUpsertException;
import org.apache.hudi.table.HoodieTable;

import org.apache.avro.generic.IndexedRecord;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;

import static org.apache.hudi.common.model.HoodieRecord.HoodieRecordType.AVRO;

/**
 * Sets the values of the format meta columns of the table format, see {@link FormatMetaColumn}, for the records an
 * update replaces in another file group, see {@link HoodieRecord#setReplacedFormatMetaColumnValues}. The
 * update-as-delete-insert write mode writes a positional delete for the located record and inserts its new version
 * into another file group, which gives the new version the values on update of the columns.
 */
final class ReplacedFormatMetaColumns {

  private ReplacedFormatMetaColumns() {
  }

  /**
   * Sets on each located record the values of the format meta columns for the record at its location: the position of
   * the record in the base file of the located file group, where the positional delete goes. The base file is the one
   * of the instant of the location if the file group has it, and its latest base file otherwise.
   *
   * @param records the deduplicated records, each with its latest location if located
   * @param table   the table
   * @return the same records, the located ones with the values set
   */
  static <T> HoodieData<HoodieRecord<T>> set(HoodieData<HoodieRecord<T>> records, HoodieTable table) {
    List<FormatMetaColumn> columns = table.isMetadataTable()
        ? Collections.emptyList() : table.getMetaClient().getTableFormat().getFormatMetaColumns();
    if (columns.isEmpty()) {
      return records;
    }
    Map<Pair<Pair<String, String>, String>, HoodieBaseFile> baseFiles = new HashMap<>();
    records.filter(HoodieRecord::isCurrentLocationKnown)
        .map(ReplacedFormatMetaColumns::location)
        .distinct()
        .collectAsList()
        .forEach(location -> baseFiles.put(location, baseFileOf(table, location)));
    if (baseFiles.isEmpty()) {
      return records;
    }
    HoodieTableMetaClient metaClient = table.getMetaClient();
    // Each base file is read once, for the positions of all the records located in it
    HoodiePairData<Pair<Pair<Pair<String, String>, String>, Long>, Object[]> values = records.filter(HoodieRecord::isCurrentLocationKnown)
        .mapToPair(record -> Pair.of(location(record), position(record)))
        .groupByKey()
        .map(locationAndPositions -> readValues(table, metaClient, columns, locationAndPositions.getKey(),
            baseFiles.get(locationAndPositions.getKey()), locationAndPositions.getValue()))
        .flatMap(List::iterator)
        .mapToPair(entry -> entry);
    HoodieData<HoodieRecord<T>> located = records.filter(HoodieRecord::isCurrentLocationKnown)
        .mapToPair(record -> Pair.of(Pair.of(location(record), position(record)), record))
        .leftOuterJoin(values)
        .values()
        .map(recordAndValues -> {
          HoodieRecord<T> record = recordAndValues.getLeft();
          Object[] replacedValues = recordAndValues.getRight().orElseThrow(() -> new HoodieUpsertException(
              "No format meta column values for record " + record.getKey() + " at " + record.getCurrentLocation()));
          record.unseal();
          record.setReplacedFormatMetaColumnValues(replacedValues);
          record.seal();
          return record;
        });
    return records.filter(record -> !record.isCurrentLocationKnown()).union(located);
  }

  private static Pair<Pair<String, String>, String> location(HoodieRecord<?> record) {
    return Pair.of(Pair.of(record.getPartitionPath(), record.getCurrentLocation().getFileId()), record.getCurrentLocation().getInstantTime());
  }

  private static HoodieBaseFile baseFileOf(HoodieTable table, Pair<Pair<String, String>, String> location) {
    String partitionPath = location.getKey().getKey();
    String fileId = location.getKey().getValue();
    Option<HoodieBaseFile> baseFile = table.getBaseFileOnlyView().getBaseFileOn(partitionPath, location.getValue(), fileId);
    return (baseFile.isPresent() ? baseFile : table.getBaseFileOnlyView().getLatestBaseFile(partitionPath, fileId))
        .orElseThrow(() -> new HoodieUpsertException("No base file to read the format meta columns from in file group " + location.getKey()));
  }

  private static long position(HoodieRecord<?> record) {
    long position = record.getCurrentPosition();
    if (!HoodieRecordLocation.isPositionValid(position)) {
      throw new HoodieUpsertException("Record " + record.getKey() + " has no position in its location " + record.getCurrentLocation());
    }
    return position;
  }

  /**
   * Reads the values the table format resolves for the records at the given positions of a base file, from the value
   * the file stores for a record and its position, see {@link BaseFileColumnResolver}. A column the file does not
   * store is null for every record.
   *
   * @return the values for each position, in the order of the columns, keyed by the location and the position
   */
  private static List<Pair<Pair<Pair<Pair<String, String>, String>, Long>, Object[]>> readValues(
      HoodieTable table, HoodieTableMetaClient metaClient, List<FormatMetaColumn> columns, Pair<Pair<String, String>, String> location,
      HoodieBaseFile baseFile, Iterable<Long> positions) {
    List<Long> sortedPositions = StreamSupport.stream(positions.spliterator(), false).sorted().collect(Collectors.toList());
    List<BaseFileColumnResolver> resolvers = columns.stream().map(column -> column.resolverFor(metaClient, baseFile)).collect(Collectors.toList());
    List<Pair<Pair<Pair<Pair<String, String>, String>, Long>, Object[]>> result = new ArrayList<>(sortedPositions.size());
    try (HoodieAvroFileReader reader = (HoodieAvroFileReader) HoodieIOFactory.getIOFactory(table.getStorage())
        .getReaderFactory(AVRO).getFileReader(table.getConfig(), baseFile.getStoragePath())) {
      HoodieSchema fileSchema = reader.getSchema();
      List<String> storedColumns = columns.stream().map(column -> column.field().name())
          .filter(name -> fileSchema.getField(name).isPresent()).collect(Collectors.toList());
      long rowCount = reader.getTotalRecords();
      ClosableIterator<IndexedRecord> rows = storedColumns.isEmpty()
          ? null : reader.getIndexedRecordIterator(fileSchema, HoodieSchemaUtils.projectSchema(fileSchema, storedColumns));
      try {
        long position = -1;
        IndexedRecord row = null;
        for (long target : sortedPositions) {
          if (target >= rowCount) {
            throw new HoodieUpsertException("Position " + target + " is out of the " + rowCount + " records of base file " + baseFile.getPath());
          }
          while (rows != null && position < target) {
            row = rows.next();
            position++;
          }
          Object[] values = new Object[columns.size()];
          for (int i = 0; i < columns.size(); i++) {
            String name = columns.get(i).field().name();
            Object storedValue = row == null || !storedColumns.contains(name) ? null : row.get(row.getSchema().getField(name).pos());
            values[i] = resolvers.get(i).valueAt(target, storedValue);
          }
          result.add(Pair.of(Pair.of(location, target), values));
        }
      } finally {
        if (rows != null) {
          rows.close();
        }
      }
    } catch (IOException e) {
      throw new HoodieIOException("Failed to read the format meta columns of base file " + baseFile.getPath(), e);
    }
    return result;
  }
}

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
import org.apache.hudi.common.function.SerializableFunction;
import org.apache.hudi.common.model.HoodieBaseFile;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieRecordLocation;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.schema.HoodieSchemaField;
import org.apache.hudi.common.schema.HoodieSchemaUtils;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.ValidationUtils;
import org.apache.hudi.common.util.collection.ClosableIterator;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.core.io.storage.HoodieAvroFileReader;
import org.apache.hudi.core.io.storage.HoodieIOFactory;
import org.apache.hudi.exception.HoodieIOException;
import org.apache.hudi.exception.HoodieUpsertException;
import org.apache.hudi.table.HoodieTable;

import org.apache.avro.generic.IndexedRecord;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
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
 * into another file group, and a global index that updates partition paths deletes the record from its partition and
 * inserts its new version into another one, which gives the new version the values on update of the columns.
 */
public final class ReplacedFormatMetaColumns {

  private ReplacedFormatMetaColumns() {
  }

  /**
   * Returns the format meta columns the table format declares, none for the metadata table.
   */
  public static List<FormatMetaColumn> getFormatMetaColumns(HoodieTable<?, ?, ?, ?> table) {
    return table.isMetadataTable() ? Collections.emptyList() : table.getMetaClient().getTableFormat().getFormatMetaColumns();
  }

  /**
   * Sets on each located record whose new version the write inserts into another file group the values of the format
   * meta columns for the record at its location: the position of the record in the base file of the located file
   * group, where the positional delete goes. The base file is the one of the instant of the location if the file group
   * has it, and its latest base file otherwise. A record that carries the values already, as the merged lookup of a
   * global index reads them with the record at the location, keeps them, and its base file is not read for it again.
   *
   * @param records each deduplicated record, with its latest location if located, and whether the write inserts a new
   *                version of it into another file group
   * @param table   the table
   * @return the same records, those with a new version with the values set
   */
  static <T> HoodieData<Pair<HoodieRecord<T>, Boolean>> set(HoodieData<Pair<HoodieRecord<T>, Boolean>> records, HoodieTable table) {
    List<FormatMetaColumn> columns = getFormatMetaColumns(table);
    if (columns.isEmpty()) {
      return records;
    }
    // The values are set on the records, so whether a record needs them does not depend on the values it has
    SerializableFunction<Pair<HoodieRecord<T>, Boolean>, Boolean> needsValues = Pair::getRight;
    // A record that carries the values already is not read for them. This is evaluated before any value is set below
    SerializableFunction<Pair<HoodieRecord<T>, Boolean>, Boolean> readsValues = recordAndNewVersion ->
        recordAndNewVersion.getRight() && recordAndNewVersion.getLeft().getReplacedFormatMetaColumnValues() == null;
    Map<Pair<Pair<String, String>, String>, HoodieBaseFile> baseFiles = new HashMap<>();
    records.filter(readsValues)
        .map(recordAndNewVersion -> location(recordAndNewVersion.getLeft()))
        .distinct()
        .collectAsList()
        .forEach(location -> baseFiles.put(location, baseFileOf(table, location)));
    if (baseFiles.isEmpty()) {
      return records;
    }
    // Each base file is read once, for the positions of all the records located in it
    HoodiePairData<Pair<Pair<Pair<String, String>, String>, Long>, Object[]> values = records.filter(readsValues)
        .mapToPair(recordAndNewVersion -> {
          HoodieRecord<T> record = recordAndNewVersion.getLeft();
          return Pair.of(location(record), Pair.of(position(record), record.getRecordKey()));
        })
        .groupByKey()
        .map(locationAndPositions -> readValues(table, locationAndPositions.getKey(), baseFiles.get(locationAndPositions.getKey()),
            locationAndPositions.getValue()))
        .flatMap(List::iterator)
        .mapToPair(entry -> entry);
    HoodieData<Pair<HoodieRecord<T>, Boolean>> located = records.filter(needsValues)
        .mapToPair(recordAndNewVersion -> {
          HoodieRecord<T> record = recordAndNewVersion.getLeft();
          return Pair.of(Pair.of(location(record), position(record)), record);
        })
        .leftOuterJoin(values)
        .values()
        .map(recordAndValues -> {
          HoodieRecord<T> record = recordAndValues.getLeft();
          if (record.getReplacedFormatMetaColumnValues() != null) {
            return Pair.of(record, true);
          }
          Object[] replacedValues = recordAndValues.getRight().orElseThrow(() -> new HoodieUpsertException(
              "No format meta column values for record " + record.getKey() + " at " + record.getCurrentLocation()));
          record.unseal();
          record.setReplacedFormatMetaColumnValues(replacedValues);
          record.seal();
          return Pair.of(record, true);
        });
    return records.filter(recordAndNewVersion -> !needsValues.apply(recordAndNewVersion)).union(located);
  }

  /**
   * Sets on each record without a location that a Spark SQL UPDATE of a table without a primary key writes for a row
   * it moves to another partition the values for the record at the location of the row, see {@link #set}. The
   * statement writes a moved row as a record at its location, which deletes it, and a record without a location with
   * the same generated record key, which inserts the new version into the partition of its values, so the new version
   * gets the values on update for the row it replaces. The record at the location has no new version, so the values
   * are read for it here.
   *
   * @param recordsWithValues the records with the values set, see {@link #set}
   * @param records           the same records before the values are set
   * @param table             the table
   * @return the records with the values set, the new versions of the moved rows included
   */
  static <T> HoodieData<Pair<HoodieRecord<T>, Boolean>> setOnMovedRecords(HoodieData<Pair<HoodieRecord<T>, Boolean>> recordsWithValues,
                                                                         HoodieData<Pair<HoodieRecord<T>, Boolean>> records,
                                                                         HoodieTable table) {
    if (getFormatMetaColumns(table).isEmpty() || BaseWriteHelper.hasRecordKeyFields(table.getMetaClient().getTableConfig())) {
      return recordsWithValues;
    }
    // A generated record key is the key of one row, so only a moved row has a record with and one without a location
    HoodiePairData<String, Boolean> unlocatedKeys = records.filter(recordAndNewVersion -> !recordAndNewVersion.getLeft().isCurrentLocationKnown())
        .mapToPair(recordAndNewVersion -> Pair.of(recordAndNewVersion.getLeft().getRecordKey(), Boolean.TRUE));
    HoodiePairData<String, Object[]> movedValues = set(records
        .filter(recordAndNewVersion -> recordAndNewVersion.getLeft().isCurrentLocationKnown() && !recordAndNewVersion.getRight())
        .mapToPair(recordAndNewVersion -> Pair.of(recordAndNewVersion.getLeft().getRecordKey(), recordAndNewVersion.getLeft()))
        .join(unlocatedKeys)
        // The values are read for the record at the location of a moved row as for a record with a new version
        .map(recordAndKey -> Pair.of(recordAndKey.getRight().getLeft(), true)), table)
        .mapToPair(recordAndNewVersion -> Pair.of(recordAndNewVersion.getLeft().getRecordKey(),
            recordAndNewVersion.getLeft().getReplacedFormatMetaColumnValues()));
    HoodieData<Pair<HoodieRecord<T>, Boolean>> unlocatedRecords = records
        .filter(recordAndNewVersion -> !recordAndNewVersion.getLeft().isCurrentLocationKnown())
        // NOTE: the record may hold an instance of [[InternalRow]] pointing into a shared, mutable buffer,
        //       so it has to be copied before the shuffle
        .mapToPair(recordAndNewVersion -> Pair.of(recordAndNewVersion.getLeft().getRecordKey(), recordAndNewVersion.getLeft().copy()))
        .leftOuterJoin(movedValues)
        .values()
        .map(recordAndValues -> {
          HoodieRecord<T> record = recordAndValues.getLeft();
          if (recordAndValues.getRight().isPresent()) {
            record.unseal();
            record.setReplacedFormatMetaColumnValues(recordAndValues.getRight().get());
            record.seal();
          }
          return Pair.of(record, false);
        });
    return recordsWithValues.filter(recordAndNewVersion -> recordAndNewVersion.getLeft().isCurrentLocationKnown()).union(unlocatedRecords);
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
   * Reads the values for the records with the given positions and keys in a base file, failing for a position out of
   * the records of the file.
   *
   * @return the values for each position, in the order of the columns, keyed by the location and the position
   */
  private static List<Pair<Pair<Pair<Pair<String, String>, String>, Long>, Object[]>> readValues(
      HoodieTable table, Pair<Pair<String, String>, String> location, HoodieBaseFile baseFile, Iterable<Pair<Long, String>> positionsAndKeys) {
    List<Pair<Long, String>> sortedPositionsAndKeys = StreamSupport.stream(positionsAndKeys.spliterator(), false)
        .sorted(Comparator.comparing(Pair::getLeft)).collect(Collectors.toList());
    List<Pair<Pair<Pair<Pair<String, String>, String>, Long>, Object[]>> result = new ArrayList<>(sortedPositionsAndKeys.size());
    try (BaseFileValues baseFileValues = new BaseFileValues(table, baseFile)) {
      for (Pair<Long, String> positionAndKey : sortedPositionsAndKeys) {
        Object[] values = baseFileValues.valuesAt(positionAndKey.getLeft(), positionAndKey.getRight());
        if (values == null) {
          throw new HoodieUpsertException("Position " + positionAndKey.getLeft() + " of record " + positionAndKey.getRight()
              + " is out of the records of base file " + baseFile.getPath());
        }
        result.add(Pair.of(Pair.of(location, positionAndKey.getLeft()), values));
      }
    }
    return result;
  }

  /**
   * Reads the values the table format resolves for records of a base file at non-decreasing positions, from the value
   * the file stores for a record and its position, see {@link BaseFileColumnResolver}. A column the file does not
   * store is null for every record. The file is opened on the first read, and read once in the order of its records,
   * projected to the stored format meta columns and, for a table that populates it, the record key meta field, which
   * checks that a position is the one of the record.
   */
  public static final class BaseFileValues implements Closeable {
    private final HoodieTable table;
    private final HoodieBaseFile baseFile;
    private final List<FormatMetaColumn> columns;
    private List<BaseFileColumnResolver> resolvers;
    private HoodieAvroFileReader reader;
    private ClosableIterator<IndexedRecord> rows;
    private long rowCount;
    // Position of each column in the projected rows, -1 for a column the file does not store
    private int[] storedPositions;
    private int recordKeyPosition = -1;
    private long lastPosition = -1;
    private long rowPosition = -1;
    private IndexedRecord row;

    public BaseFileValues(HoodieTable table, HoodieBaseFile baseFile) {
      this.table = table;
      this.baseFile = baseFile;
      this.columns = getFormatMetaColumns(table);
    }

    /**
     * Returns the values of the format meta columns for the record with the given key at the given position of the
     * base file, or null when the position is out of the records of the file. Fails when the file stores another key
     * at the position, see {@link #isInFile}.
     *
     * @param position  position of the record in the base file, not less than the position of the previous call
     * @param recordKey key of the record
     */
    public Object[] valuesAt(long position, String recordKey) {
      if (!isInFile(position, recordKey)) {
        return null;
      }
      if (resolvers == null) {
        HoodieTableMetaClient metaClient = table.getMetaClient();
        resolvers = columns.stream().map(column -> column.resolverFor(metaClient, baseFile)).collect(Collectors.toList());
      }
      Object[] values = new Object[columns.size()];
      for (int i = 0; i < columns.size(); i++) {
        Object storedValue = storedPositions[i] < 0 ? null : row.get(storedPositions[i]);
        values[i] = resolvers.get(i).valueAt(position, storedValue);
      }
      return values;
    }

    /**
     * Returns whether the given position is in the records of the base file. Fails when the file stores another key at
     * the position, as the position would then not be the one of the record. A file that stores no key, or an empty
     * one, for the record, as a table that does not populate the record key meta field, is not checked.
     *
     * @param position  position of the record in the base file, not less than the position of the previous call
     * @param recordKey key of the record
     */
    private boolean isInFile(long position, String recordKey) {
      ValidationUtils.checkArgument(position >= lastPosition,
          () -> "Positions have to be read in order, got " + position + " after " + lastPosition + " in base file " + baseFile.getPath());
      lastPosition = position;
      if (reader == null) {
        open();
      }
      if (position >= rowCount) {
        return false;
      }
      while (rows != null && rowPosition < position) {
        row = rows.next();
        rowPosition++;
      }
      if (recordKeyPosition >= 0) {
        Object storedKey = row.get(recordKeyPosition);
        if (storedKey != null && storedKey.toString().length() > 0 && !storedKey.toString().equals(recordKey)) {
          throw new HoodieUpsertException("Record " + recordKey + " is not at position " + position + " of base file " + baseFile.getPath()
              + ", which holds record " + storedKey);
        }
      }
      return true;
    }

    private void open() {
      try {
        reader = (HoodieAvroFileReader) HoodieIOFactory.getIOFactory(table.getStorage())
            .getReaderFactory(AVRO).getFileReader(table.getConfig(), baseFile.getStoragePath());
        HoodieSchema fileSchema = reader.getSchema();
        List<String> projectedColumns = columns.stream().map(column -> column.field().name())
            .filter(name -> fileSchema.getField(name).isPresent()).collect(Collectors.toList());
        if (table.getMetaClient().getTableConfig().isRecordKeyPopulated() && fileSchema.getField(HoodieRecord.RECORD_KEY_METADATA_FIELD).isPresent()) {
          projectedColumns.add(HoodieRecord.RECORD_KEY_METADATA_FIELD);
        }
        rowCount = reader.getTotalRecords();
        storedPositions = new int[columns.size()];
        if (projectedColumns.isEmpty()) {
          Arrays.fill(storedPositions, -1);
          return;
        }
        HoodieSchema projectedSchema = HoodieSchemaUtils.projectSchema(fileSchema, projectedColumns);
        for (int i = 0; i < columns.size(); i++) {
          Option<HoodieSchemaField> field = projectedSchema.getField(columns.get(i).field().name());
          storedPositions[i] = field.isPresent() ? field.get().pos() : -1;
        }
        recordKeyPosition = projectedSchema.getField(HoodieRecord.RECORD_KEY_METADATA_FIELD).map(HoodieSchemaField::pos).orElse(-1);
        rows = reader.getIndexedRecordIterator(fileSchema, projectedSchema);
      } catch (IOException e) {
        throw new HoodieIOException("Failed to read the format meta columns of base file " + baseFile.getPath(), e);
      }
    }

    @Override
    public void close() {
      try {
        if (rows != null) {
          rows.close();
        }
      } finally {
        if (reader != null) {
          reader.close();
        }
      }
    }
  }
}

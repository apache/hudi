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

package org.apache.hudi.table.format;

import org.apache.hudi.client.model.HoodieFlinkRecord;
import org.apache.hudi.common.bloom.BloomFilter;
import org.apache.hudi.common.config.HoodieConfig;
import org.apache.hudi.common.model.HoodieFileFormat;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.collection.ClosableIterator;
import org.apache.hudi.common.util.collection.CloseableMappingIterator;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.core.io.storage.HoodieAvroFileReader;
import org.apache.hudi.core.io.storage.HoodieIOFactory;
import org.apache.hudi.exception.HoodieIOException;
import org.apache.hudi.source.ExpressionPredicates;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.util.AvroToRowDataConverters;
import org.apache.hudi.util.HoodieSchemaConverter;

import org.apache.avro.generic.IndexedRecord;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.RowType;

import java.io.IOException;
import java.util.List;
import java.util.Set;

/**
 * ORC reader for Flink {@link RowData} base files.
 */
public class HoodieRowDataOrcReader implements HoodieRowDataFileReader {

  private final HoodieAvroFileReader avroOrcReader;

  public HoodieRowDataOrcReader(HoodieStorage storage, StoragePath path) {
    try {
      this.avroOrcReader = (HoodieAvroFileReader) HoodieIOFactory.getIOFactory(storage)
          .getReaderFactory(HoodieRecord.HoodieRecordType.AVRO)
          .getFileReader(new HoodieConfig(), path, HoodieFileFormat.ORC, Option.empty());
    } catch (IOException e) {
      throw new HoodieIOException("Failed to create ORC reader for " + path, e);
    }
  }

  public ClosableIterator<RowData> getRowDataIterator(HoodieSchema requiredSchema) throws IOException {
    RowType rowType = (RowType) HoodieSchemaConverter.convertToDataType(requiredSchema).getLogicalType();
    AvroToRowDataConverters.AvroToRowDataConverter converter = AvroToRowDataConverters.createRowConverter(rowType);
    ClosableIterator<IndexedRecord> avroItr = avroOrcReader.getIndexedRecordIterator(getSchema(), requiredSchema);
    return new CloseableMappingIterator<>(avroItr, record -> (RowData) converter.convert(record));
  }

  @Override
  public ClosableIterator<RowData> getRowDataIterator(
      HoodieSchema dataSchema,
      HoodieSchema requiredSchema,
      InternalSchemaManager internalSchemaManager,
      List<ExpressionPredicates.Predicate> predicates) throws IOException {
    RowType rowType = (RowType) HoodieSchemaConverter.convertToDataType(requiredSchema).getLogicalType();
    AvroToRowDataConverters.AvroToRowDataConverter converter = AvroToRowDataConverters.createRowConverter(rowType);
    ClosableIterator<IndexedRecord> avroItr = avroOrcReader.getIndexedRecordIterator(dataSchema, requiredSchema);
    return new CloseableMappingIterator<>(avroItr, record -> (RowData) converter.convert(record));
  }

  @Override
  public String[] readMinMaxRecordKeys() {
    return avroOrcReader.readMinMaxRecordKeys();
  }

  @Override
  public BloomFilter readBloomFilter() {
    return avroOrcReader.readBloomFilter();
  }

  @Override
  public Set<Pair<String, Long>> filterRowKeys(Set<String> candidateRowKeys) {
    return avroOrcReader.filterRowKeys(candidateRowKeys);
  }

  @Override
  public ClosableIterator<HoodieRecord<RowData>> getRecordIterator(HoodieSchema readerSchema, HoodieSchema requestedSchema) throws IOException {
    return new CloseableMappingIterator<>(
        getRowDataIterator(readerSchema, requestedSchema, InternalSchemaManager.DISABLED, java.util.Collections.emptyList()),
        HoodieFlinkRecord::new);
  }

  @Override
  public HoodieSchema getSchema() {
    return avroOrcReader.getSchema();
  }

  @Override
  public void close() {
    avroOrcReader.close();
  }

  @Override
  public long getTotalRecords() {
    return avroOrcReader.getTotalRecords();
  }

  @Override
  public ClosableIterator<String> getRecordKeyIterator() throws IOException {
    return avroOrcReader.getRecordKeyIterator();
  }
}

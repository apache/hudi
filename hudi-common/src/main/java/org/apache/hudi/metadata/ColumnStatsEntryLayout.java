/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.hudi.metadata;

import org.apache.hudi.avro.model.HoodieMetadataRecord;
import org.apache.hudi.common.avro.HoodieAvroUtils;
import org.apache.hudi.common.avro.HoodieAvroWrapperUtils;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.schema.HoodieSchemaUtils;
import org.apache.hudi.metadata.stats.ValueMetadata;
import org.apache.hudi.metadata.stats.ValueType;

import org.apache.avro.Schema;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;

import static org.apache.hudi.metadata.HoodieMetadataPayload.COLUMN_STATS_FIELD_COLUMN_NAME;
import static org.apache.hudi.metadata.HoodieMetadataPayload.COLUMN_STATS_FIELD_FILE_NAME;
import static org.apache.hudi.metadata.HoodieMetadataPayload.COLUMN_STATS_FIELD_IS_DELETED;
import static org.apache.hudi.metadata.HoodieMetadataPayload.COLUMN_STATS_FIELD_IS_TIGHT_BOUND;
import static org.apache.hudi.metadata.HoodieMetadataPayload.COLUMN_STATS_FIELD_MAX_VALUE;
import static org.apache.hudi.metadata.HoodieMetadataPayload.COLUMN_STATS_FIELD_MIN_VALUE;
import static org.apache.hudi.metadata.HoodieMetadataPayload.COLUMN_STATS_FIELD_NULL_COUNT;
import static org.apache.hudi.metadata.HoodieMetadataPayload.COLUMN_STATS_FIELD_TOTAL_SIZE;
import static org.apache.hudi.metadata.HoodieMetadataPayload.COLUMN_STATS_FIELD_TOTAL_UNCOMPRESSED_SIZE;
import static org.apache.hudi.metadata.HoodieMetadataPayload.COLUMN_STATS_FIELD_VALUE_COUNT;
import static org.apache.hudi.metadata.HoodieMetadataPayload.COLUMN_STATS_FIELD_VALUE_TYPE;
import static org.apache.hudi.metadata.HoodieMetadataPayload.COLUMN_STATS_FIELD_VALUE_TYPE_ADDITIONAL_INFO;
import static org.apache.hudi.metadata.HoodieMetadataPayload.COLUMN_STATS_FIELD_VALUE_TYPE_ORDINAL;
import static org.apache.hudi.metadata.HoodieMetadataPayload.SCHEMA_FIELD_ID_COLUMN_STATS;

/**
 * The layout of a stored column stats or partition stats entry, which the decoders of the stored
 * bytes of the entries read, whatever the row of an engine they decode into: the schema an entry is
 * read with, the position of each field of it, the wrappers of its minimum and maximum, and which
 * entries the payload of the index gives back as they are stored.
 *
 * <p>An entry is read by resolving the schema it was written with against {@link #READER_SCHEMA},
 * the way a record reader given both schemas resolves them; the positions are those of the fields of
 * {@link #ENTRY_SCHEMA}, the schema of {@code HoodieMetadataColumnStats}.
 */
public final class ColumnStatsEntryLayout {

  /** The metadata record with only its column stats entry. */
  public static final Schema READER_SCHEMA = HoodieSchemaUtils.projectSchema(
      HoodieSchema.fromAvroSchema(HoodieMetadataRecord.getClassSchema()), Collections.singletonList(SCHEMA_FIELD_ID_COLUMN_STATS)).toAvroSchema();
  /** The union of null and the column stats entry, the one field of {@link #READER_SCHEMA}. */
  public static final Schema ENTRY_OR_NULL_SCHEMA = READER_SCHEMA.getField(SCHEMA_FIELD_ID_COLUMN_STATS).schema();
  /** The column stats entry. */
  public static final Schema ENTRY_SCHEMA = HoodieAvroUtils.unwrapNullable(ENTRY_OR_NULL_SCHEMA);

  public static final int FILE_NAME = position(COLUMN_STATS_FIELD_FILE_NAME);
  public static final int COLUMN_NAME = position(COLUMN_STATS_FIELD_COLUMN_NAME);
  public static final int MIN_VALUE = position(COLUMN_STATS_FIELD_MIN_VALUE);
  public static final int MAX_VALUE = position(COLUMN_STATS_FIELD_MAX_VALUE);
  public static final int VALUE_COUNT = position(COLUMN_STATS_FIELD_VALUE_COUNT);
  public static final int NULL_COUNT = position(COLUMN_STATS_FIELD_NULL_COUNT);
  public static final int TOTAL_SIZE = position(COLUMN_STATS_FIELD_TOTAL_SIZE);
  public static final int TOTAL_UNCOMPRESSED_SIZE = position(COLUMN_STATS_FIELD_TOTAL_UNCOMPRESSED_SIZE);
  public static final int IS_DELETED = position(COLUMN_STATS_FIELD_IS_DELETED);
  public static final int IS_TIGHT_BOUND = position(COLUMN_STATS_FIELD_IS_TIGHT_BOUND);
  public static final int VALUE_TYPE = position(COLUMN_STATS_FIELD_VALUE_TYPE);

  /** The value type of an entry, of the non-null branch of its field. */
  public static final Schema VALUE_TYPE_SCHEMA = HoodieAvroUtils.unwrapNullable(ENTRY_SCHEMA.getFields().get(VALUE_TYPE).schema());
  public static final int VALUE_TYPE_ORDINAL = VALUE_TYPE_SCHEMA.getField(COLUMN_STATS_FIELD_VALUE_TYPE_ORDINAL).pos();
  public static final int VALUE_TYPE_ADDITIONAL_INFO = VALUE_TYPE_SCHEMA.getField(COLUMN_STATS_FIELD_VALUE_TYPE_ADDITIONAL_INFO).pos();

  // The wrappers of a minimum or a maximum, whose unions list the same branches: the branches other than null, in their order
  private static final List<Schema> BRANCHES = ENTRY_SCHEMA.getFields().get(MIN_VALUE).schema().getTypes();
  private static final List<Schema> WRAPPERS = BRANCHES.stream()
      .filter(type -> type.getType() != Schema.Type.NULL).collect(Collectors.toList());
  // The wrapper of each branch, or -1 for null
  private static final int[] WRAPPER_OF_BRANCH = BRANCHES.stream()
      .mapToInt(type -> type.getType() == Schema.Type.NULL ? -1 : wrapperNamed(type.getName())).toArray();
  // The wrapper of each value type, by its ordinal, or -1 for a type of no wrapper
  private static final int[] WRAPPER_OF_VALUE_TYPE = Arrays.stream(ValueType.values())
      .mapToInt(valueType -> wrapperNamed(valueType.getPrimitiveWrapperClass().getSimpleName())).toArray();
  // Whether the payload keeps each wrapper for an entry without a value type
  private static final boolean[] KEPT_BY_REWRAP = keptByRewrapByWrapper();
  // Whether a minimum or a maximum in each wrapper can be part of an entry the payload gives back as it is stored
  private static final boolean[] MAY_READ_AS_STORED = mayReadAsStoredByWrapper();

  private ColumnStatsEntryLayout() {
  }

  /** The number of wrappers of a minimum or a maximum. */
  public static int wrapperCount() {
    return WRAPPERS.size();
  }

  /** The schema of a wrapper of a minimum or a maximum, a record of one field named value. */
  public static Schema wrapperSchema(int wrapper) {
    return WRAPPERS.get(wrapper);
  }

  public static String wrapperName(int wrapper) {
    return WRAPPERS.get(wrapper).getName();
  }

  /**
   * The wrapper of a branch of the union of a minimum or a maximum in {@link #ENTRY_SCHEMA}, or -1
   * for null.
   */
  static int wrapperOfBranch(int branch) {
    return WRAPPER_OF_BRANCH[branch];
  }

  /**
   * Whether a minimum or a maximum in the wrapper can be part of an entry the payload of the index
   * gives back as it is stored: a wrapper the payload keeps for an entry without a value type, or the
   * wrapper of a value type.
   */
  static boolean mayReadAsStored(int wrapper) {
    return MAY_READ_AS_STORED[wrapper];
  }

  /**
   * Whether the payload of the index reads an entry back as it is stored: the entry has a file name
   * and a column name, and either it has no value type and the payload keeps the wrapper of its
   * minimum and its maximum, or its value type is one the payload writes back as stored and the
   * minimum and the maximum are stored in the wrapper of the type, in the form the type writes them.
   *
   * @param hasNames       whether the entry has a file name and a column name.
   * @param valueTypeSet   whether the entry has a value type, of the given ordinal and additional info.
   * @param typeOrdinal    the ordinal of the value type, read only with one.
   * @param additionalInfo the additional info of the value type, read only with one.
   * @param minWrapper     the wrapper of the minimum, -1 for none.
   * @param minValue       the value of the wrapper of the minimum, given as {@link ValueType#readsBackAsStored} takes it.
   * @param maxWrapper     the wrapper of the maximum, -1 for none.
   * @param maxValue       the value of the wrapper of the maximum, given as the minimum is.
   */
  public static boolean readsAsStored(boolean hasNames, boolean valueTypeSet, int typeOrdinal, String additionalInfo,
                                      int minWrapper, Object minValue, int maxWrapper, Object maxValue) {
    if (!hasNames) {
      return false;
    }
    if (!valueTypeSet) {
      return keptWithoutValueType(minWrapper) && keptWithoutValueType(maxWrapper);
    }
    if (!ValueMetadata.readsBackAsStored(typeOrdinal, additionalInfo)) {
      return false;
    }
    ValueType valueType = ValueType.fromOrdinal(typeOrdinal);
    return readsBoundAsStored(valueType, minWrapper, minValue) && readsBoundAsStored(valueType, maxWrapper, maxValue);
  }

  private static boolean keptWithoutValueType(int wrapper) {
    return wrapper < 0 || KEPT_BY_REWRAP[wrapper];
  }

  private static boolean readsBoundAsStored(ValueType valueType, int wrapper, Object value) {
    return wrapper < 0 || (wrapper == WRAPPER_OF_VALUE_TYPE[valueType.ordinal()] && valueType.readsBackAsStored(value));
  }

  private static int position(String field) {
    return ENTRY_SCHEMA.getField(field).pos();
  }

  private static boolean[] keptByRewrapByWrapper() {
    boolean[] kept = new boolean[WRAPPERS.size()];
    for (int wrapper = 0; wrapper < kept.length; wrapper++) {
      kept[wrapper] = HoodieAvroWrapperUtils.isKeptByRewrap(wrapperName(wrapper));
    }
    return kept;
  }

  private static boolean[] mayReadAsStoredByWrapper() {
    boolean[] may = KEPT_BY_REWRAP.clone();
    for (int wrapper : WRAPPER_OF_VALUE_TYPE) {
      if (wrapper >= 0) {
        may[wrapper] = true;
      }
    }
    return may;
  }

  private static int wrapperNamed(String name) {
    for (int i = 0; i < WRAPPERS.size(); i++) {
      if (WRAPPERS.get(i).getName().equals(name)) {
        return i;
      }
    }
    return -1;
  }
}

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

package org.apache.hudi.keygen;

import org.apache.hudi.client.transaction.TransactionManager;
import org.apache.hudi.common.avro.HoodieAvroUtils;
import org.apache.hudi.common.config.HoodieConfig;
import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.fs.FSUtils;
import org.apache.hudi.common.model.HoodieCommitMetadata;
import org.apache.hudi.common.model.HoodieLogFile;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieRecord.HoodieRecordType;
import org.apache.hudi.common.model.HoodieWriteStat;
import org.apache.hudi.common.model.WriteOperationType;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.schema.HoodieSchemaUtils;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.HoodieTableVersion;
import org.apache.hudi.common.table.log.HoodieLogFormat;
import org.apache.hudi.common.table.log.block.HoodieDataBlock;
import org.apache.hudi.common.table.log.block.HoodieLogBlock;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.table.timeline.TimelineUtils;
import org.apache.hudi.common.util.ConfigUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.PartitionPathEncodeUtils;
import org.apache.hudi.common.util.ReflectionUtils;
import org.apache.hudi.common.util.StringUtils;
import org.apache.hudi.common.util.collection.ClosableIterator;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.core.io.storage.HoodieFileReader;
import org.apache.hudi.core.io.storage.HoodieIOFactory;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.exception.HoodieIOException;
import org.apache.hudi.exception.HoodieKeyException;
import org.apache.hudi.keygen.constant.ComplexKeyGenEncoding;
import org.apache.hudi.keygen.constant.KeyGeneratorOptions;
import org.apache.hudi.keygen.constant.KeyGeneratorType;
import org.apache.hudi.keygen.parser.BaseHoodieDateTimeParser;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StoragePath;

import lombok.extern.slf4j.Slf4j;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.generic.IndexedRecord;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.stream.Collectors;

import static org.apache.hudi.common.table.timeline.InstantComparison.GREATER_THAN;
import static org.apache.hudi.common.table.timeline.InstantComparison.compareTimestamps;
import static org.apache.hudi.config.HoodieWriteConfig.COMPLEX_KEYGEN_NEW_ENCODING;
import static org.apache.hudi.config.HoodieWriteConfig.ENABLE_COMPLEX_KEYGEN_VALIDATION;
import static org.apache.hudi.config.HoodieWriteConfig.WRITE_TABLE_VERSION;
import static org.apache.hudi.keygen.KeyGenerator.DEFAULT_COLUMN_VALUE_SEPARATOR;
import static org.apache.hudi.keygen.KeyGenerator.DEFAULT_RECORD_KEY_PARTS_SEPARATOR;
import static org.apache.hudi.keygen.KeyGenerator.EMPTY_RECORDKEY_PLACEHOLDER;
import static org.apache.hudi.keygen.KeyGenerator.NULL_RECORDKEY_PLACEHOLDER;
import static org.apache.hudi.keygen.KeyGenerator.constructRecordKey;

@Slf4j
public class KeyGenUtils {

  /**
   * How many of the most recent ingesting commits to inspect when deducing the record key encoding from data. Bounded so
   * that a table whose latest commits wrote no data files does not turn the upgrade into a full timeline scan.
   */
  private static final int MAX_INSTANTS_SCANNED_FOR_ENCODING = 20;

  /**
   * Operations that rewrite records other commits keyed (and stamped), so a record they wrote does not show how the
   * table's last writer keys records.
   */
  private static final Set<WriteOperationType> REWRITING_OPERATIONS = new HashSet<>(Arrays.asList(
      WriteOperationType.CLUSTER, WriteOperationType.COMPACT, WriteOperationType.LOG_COMPACT));

  protected static final String HUDI_DEFAULT_PARTITION_PATH = PartitionPathEncodeUtils.DEFAULT_PARTITION_PATH;
  public static final String DEFAULT_PARTITION_PATH_SEPARATOR = "/";
  public static final String RECORD_KEY_GEN_PARTITION_ID_CONFIG = "_hoodie.record.key.gen.partition.id";
  public static final String RECORD_KEY_GEN_INSTANT_TIME_CONFIG = "_hoodie.record.key.gen.instant.time";

  /**
   * Infers the key generator type based on the record key and partition fields.
   * <p>
   * (1) partition field is empty: {@link KeyGeneratorType#NON_PARTITION};
   * (2) Only one partition field and one record key field: {@link KeyGeneratorType#SIMPLE};
   * (3) More than one partition and/or record key fields: {@link KeyGeneratorType#COMPLEX}.
   *
   * @param recordsKeyFields Record key field list.
   * @param partitionFields  Partition field list.
   * @return Inferred key generator type.
   */
  public static KeyGeneratorType inferKeyGeneratorType(
      Option<String> recordsKeyFields, String partitionFields) {
    int numRecordKeyFields = recordsKeyFields.map(keyStr -> getRecordKeyFields(keyStr).size()).orElse(0);
    KeyGeneratorType partitionKeyGeneratorType = inferKeyGeneratorTypeFromPartitionFields(partitionFields);
    if (numRecordKeyFields <= 1) {
      return partitionKeyGeneratorType;
    } else {
      // More than one record key fields are configured
      if (partitionKeyGeneratorType == KeyGeneratorType.SIMPLE) {
        // if there is a single partition field configured but multiple record key fields, key generator type
        // should be COMPLEX and not SIMPLE
        return KeyGeneratorType.COMPLEX;
      } else {
        // partition generator type is COMPLEX, CUSTOM or NON_PARTITION. In all these cases, partition
        // generator type determines the key generator type
        return partitionKeyGeneratorType;
      }
    }
  }

  // When auto record key gen is enabled, our inference will be based on partition path only.
  static KeyGeneratorType inferKeyGeneratorTypeFromPartitionFields(String partitionFields) {
    if (!StringUtils.isNullOrEmpty(partitionFields)) {
      String[] partitionFieldsArray = partitionFields.split(",");
      if (partitionFieldsArray[0].contains(BaseKeyGenerator.CUSTOM_KEY_GENERATOR_SPLIT_REGEX)) {
        return KeyGeneratorType.CUSTOM;
      } else if (partitionFieldsArray.length == 1) {
        return KeyGeneratorType.SIMPLE;
      } else {
        return KeyGeneratorType.COMPLEX;
      }
    }
    return KeyGeneratorType.NON_PARTITION;
  }

  /**
   * Fetches record key from the GenericRecord.
   *
   * @param genericRecord   generic record of interest.
   * @param keyGeneratorOpt Optional BaseKeyGenerator. If not, meta field will be used.
   * @return the record key for the passed in generic record.
   */
  public static String getRecordKeyFromGenericRecord(GenericRecord genericRecord, Option<BaseKeyGenerator> keyGeneratorOpt) {
    return keyGeneratorOpt.isPresent() ? keyGeneratorOpt.get().getRecordKey(genericRecord) : genericRecord.get(HoodieRecord.RECORD_KEY_METADATA_FIELD).toString();
  }

  /**
   * Fetches partition path from the GenericRecord.
   *
   * @param genericRecord   generic record of interest.
   * @param keyGeneratorOpt Optional BaseKeyGenerator. If not, meta field will be used.
   * @return the partition path for the passed in generic record.
   */
  public static String getPartitionPathFromGenericRecord(GenericRecord genericRecord, Option<BaseKeyGenerator> keyGeneratorOpt) {
    return keyGeneratorOpt.isPresent() ? keyGeneratorOpt.get().getPartitionPath(genericRecord) : genericRecord.get(HoodieRecord.PARTITION_PATH_METADATA_FIELD).toString();
  }

  /**
   * Extracts the record key fields in strings out of the given record key,
   * this is the reverse operation of {@link #getRecordKey(GenericRecord, String, boolean)}.
   *
   * @see SimpleAvroKeyGenerator
   * @see org.apache.hudi.keygen.ComplexAvroKeyGenerator
   */
  public static String[] extractRecordKeys(String recordKey) {
    return extractRecordKeysByFields(recordKey, Collections.emptyList());
  }

  public static String[] extractRecordKeysByFields(String recordKey, List<String> fields) {
    // if there is no ',' and ':', then it's a key value
    if (!recordKey.contains(DEFAULT_RECORD_KEY_PARTS_SEPARATOR) || !recordKey.contains(DEFAULT_COLUMN_VALUE_SEPARATOR)) {
      return new String[] {recordKey};
    }
    // complex key case
    // Here we're reducing memory allocation for substrings and use index positions,
    // because for bucket index this will be called for each record, which leads to GC overhead
    int keyValueSep1;
    int keyValueSep2;
    int commaPosition;
    String currentField;
    String currentValue;
    List<String> values = new ArrayList<>();
    int processed = 0;
    while (processed < recordKey.length()) {
      // note that keyValueSeps and commaPosition are absolute
      keyValueSep1 = recordKey.indexOf(DEFAULT_COLUMN_VALUE_SEPARATOR, processed);
      currentField = recordKey.substring(processed, keyValueSep1);
      keyValueSep2 = recordKey.indexOf(DEFAULT_COLUMN_VALUE_SEPARATOR, keyValueSep1 + 1);
      if (fields.isEmpty() || (fields.size() == 1 && fields.get(0).isEmpty()) || fields.contains(currentField)) {
        if (keyValueSep2 < 0) {
          // there is no next key value pair
          currentValue = recordKey.substring(keyValueSep1 + 1);
          processed = recordKey.length();
        } else {
          // looking for ',' in reverse order to support multiple ',' in key values by looking for the latest ','
          commaPosition = recordKey.lastIndexOf(DEFAULT_RECORD_KEY_PARTS_SEPARATOR, keyValueSep2);
          // commaPosition could be -1 if didn't find ',', or we could find ',' from previous key-value pair ('col1:val1,...')
          // also we could have the last value with ':', so need to check if keyValueSep2 > 0
          while (commaPosition < keyValueSep1 && keyValueSep2 > 0) {
            // If we have key value as a timestamp with ':',
            // then we continue to skip ':' until before the next ':' there is a ',' character.
            // For instance, 'col1:val1,col2:2014-10-22 13:50:42,col3:val3'
            //                              ^             ^  ^       ^
            //   1)              keyValueSep1          skip  skip    keyValueSep2
            //                                                  ^
            //                                                  commaPosition
            //   2)                         |   currentValue    |
            //                                                  ^
            //   3)                                             processed
            keyValueSep2 = recordKey.indexOf(DEFAULT_COLUMN_VALUE_SEPARATOR, keyValueSep2 + 1);
            commaPosition = recordKey.lastIndexOf(DEFAULT_RECORD_KEY_PARTS_SEPARATOR, keyValueSep2);
          }
          if (commaPosition > 0) {
            currentValue = recordKey.substring(keyValueSep1 + 1, commaPosition);
            processed = commaPosition + 1;
          } else {
            // it could be the last value with many ':', in this case we wouldn't find any ',' before
            currentValue = recordKey.substring(keyValueSep1 + 1);
            processed = recordKey.length();
          }
        }
        // here could be any logic of conditional replacing of currentValue
        if (currentValue.equals(NULL_RECORDKEY_PLACEHOLDER)) {
          values.add(null);
        } else if (currentValue.equals(EMPTY_RECORDKEY_PLACEHOLDER)) {
          values.add("");
        } else {
          values.add(currentValue);
        }
      } else {
        if (keyValueSep2 < 0) {
          processed = recordKey.length();
        } else {
          commaPosition = recordKey.lastIndexOf(DEFAULT_RECORD_KEY_PARTS_SEPARATOR, keyValueSep2);
          while (commaPosition < keyValueSep1) {
            // described above
            keyValueSep2 = recordKey.indexOf(DEFAULT_COLUMN_VALUE_SEPARATOR, keyValueSep2 + 1);
            commaPosition = recordKey.lastIndexOf(DEFAULT_RECORD_KEY_PARTS_SEPARATOR, keyValueSep2);
          }
          if (commaPosition < 0) {
            // if something went wrong, and there is no ',', we should stop here, and pass the whole recordKey,
            // otherwise processed = commaPosition + 1 would lead to infinite loop
            processed = recordKey.length();
          } else {
            processed = commaPosition + 1;
          }
        }
      }
    }
    return values.isEmpty() ? new String[] {recordKey} : values.toArray(new String[0]);
  }

  public static String getRecordKey(GenericRecord record, List<String> recordKeyFields, boolean consistentLogicalTimestampEnabled) {
    BiFunction<String, Integer, String> valueFunction = (recordKeyField, index) -> {
      try {
        return HoodieAvroUtils.getNestedFieldValAsString(record, recordKeyField, false, consistentLogicalTimestampEnabled);
      } catch (HoodieException e) {
        throw new HoodieKeyException("Record key field '" + recordKeyField + "' does not exist in the input record");
      }
    };
    return constructRecordKey(recordKeyFields.toArray(new String[]{}), valueFunction);
  }

  public static String getRecordPartitionPath(GenericRecord record,
                                              List<String> partitionPathFields,
                                              boolean hiveStylePartitioning,
                                              boolean encodePartitionPath,
                                              boolean slashSeparatedDatePartitioning,
                                              boolean consistentLogicalTimestampEnabled) {
    if (partitionPathFields.isEmpty()) {
      return "";
    }

    StringBuilder partitionPath = new StringBuilder();
    for (int i = 0; i < partitionPathFields.size(); i++) {
      String partitionPathField = partitionPathFields.get(i);
      String fieldVal = HoodieAvroUtils.getNestedFieldValAsString(record, partitionPathField, true, consistentLogicalTimestampEnabled);
      if (fieldVal == null || fieldVal.isEmpty()) {
        if (hiveStylePartitioning) {
          partitionPath.append(partitionPathField).append("=");
        }
        partitionPath.append(HUDI_DEFAULT_PARTITION_PATH);
      } else {
        if (encodePartitionPath) {
          fieldVal = PartitionPathEncodeUtils.escapePathName(fieldVal);
        }
        // NOTE: See [[slashSeparateDateValue]] on which dashes suppress the substitution. It runs
        //       before the hive-style prefix so that the guard inspects the bare value, matching
        //       [[PartitionPathFormatterBase#combine]] -- on "dt=-5" no guard could ever fire
        if (partitionPathFields.size() == 1 && slashSeparatedDatePartitioning) {
          fieldVal = slashSeparateDateValue(fieldVal);
        }
        if (hiveStylePartitioning) {
          fieldVal = partitionPathField + "=" + fieldVal;
        }
        partitionPath.append(fieldVal);
      }
      if (i != partitionPathFields.size() - 1) {
        partitionPath.append(DEFAULT_PARTITION_PATH_SEPARATOR);
      }
    }
    return partitionPath.toString();
  }

  public static String getRecordKey(GenericRecord record, String recordKeyField, boolean consistentLogicalTimestampEnabled) {
    String recordKey = HoodieAvroUtils.getNestedFieldValAsString(record, recordKeyField, true, consistentLogicalTimestampEnabled);
    if (recordKey == null || recordKey.isEmpty()) {
      throw new HoodieKeyException("recordKey value: \"" + recordKey + "\" for field: \"" + recordKeyField + "\" cannot be null or empty.");
    }
    return recordKey;
  }

  public static String getPartitionPath(GenericRecord record, String partitionPathField,
                                        boolean hiveStylePartitioning, boolean encodePartitionPath,
                                        boolean slashSeparatedDatePartitioning,
                                        boolean consistentLogicalTimestampEnabled) {
    String partitionPath = HoodieAvroUtils.getNestedFieldValAsString(record, partitionPathField, true, consistentLogicalTimestampEnabled);
    if (partitionPath == null || partitionPath.isEmpty()) {
      partitionPath = HUDI_DEFAULT_PARTITION_PATH;
    }
    if (encodePartitionPath) {
      partitionPath = PartitionPathEncodeUtils.escapePathName(partitionPath);
    }
    // NOTE: See [[slashSeparateDateValue]] on which dashes suppress the substitution. It runs
    //       before the hive-style prefix so that the guard inspects the bare value, matching
    //       [[PartitionPathFormatterBase#combine]] -- on "dt=-5" no guard could ever fire
    if (slashSeparatedDatePartitioning) {
      partitionPath = slashSeparateDateValue(partitionPath);
    }
    if (hiveStylePartitioning) {
      partitionPath = partitionPathField + "=" + partitionPath;
    }
    return partitionPath;
  }

  /**
   * Turns a {@code yyyy-MM-dd} formatted date value into the {@code yyyy/MM/dd} directory structure
   * requested by {@code hoodie.datasource.write.slash.separated.date.partitioning}.
   *
   * <p>A value whose dash-delimited tokens would produce a path-breaking segment -- an empty
   * token, {@code "."} or {@code ".."} -- is returned as-is, because the resulting path does not
   * survive the round trip back from storage:
   *
   * <ul>
   *   <li>empty token, leading -- {@code "-5"} becomes {@code "/5"}, and an absolute
   *   relative-partition-path is resolved inconsistently:
   *   {@code FSUtils#constructAbsolutePath(String, String)} chops the leading {@code "/"} while the
   *   {@link org.apache.hudi.storage.StoragePath} overload used by
   *   {@code AbstractTableFileSystemView} lets it URI-resolve away the table base path (the writer
   *   lands in {@code "<base>/5"} but the file-system view in {@code "/5"}, and {@code "-"}
   *   resolves to the base path itself)</li>
   *   <li>empty token, trailing or interior -- {@code "5-"} becomes {@code "5/"}, which
   *   {@code StoragePath} normalizes back to {@code "5"}, and {@code "a--b"} becomes
   *   {@code "a//b"}, which {@code URI.normalize()} collapses to {@code "a/b"} -- either way the
   *   writer records a partition string that no longer names its directory, so
   *   {@code FSUtils#getFileName} slices the file name at the wrong offset and the metadata-table
   *   FILES partition ends up with a truncated entry</li>
   *   <li>dot segment -- {@code "2026-.-05"} becomes {@code "2026/./05"}, which URI-normalizes to
   *   {@code "2026/05"}, and {@code "..-a"} becomes {@code "../a"}, which resolves OUTSIDE the
   *   table base path entirely ({@code PartitionPathEncodeUtils#escapePathName} leaves dots and
   *   dashes alone, so url-encoding does not neutralize this)</li>
   * </ul>
   *
   * <p>None of these values is a date to begin with, so nothing is lost by not slashing them.
   */
  private static String slashSeparateDateValue(String partitionPath) {
    return hasPathBreakingDash(partitionPath) ? partitionPath : partitionPath.replace('-', '/');
  }

  /**
   * Whether substituting the dashes in {@code partitionPath} would yield a path-breaking segment:
   * any dash-delimited token that is empty (a leading, trailing or doubled dash), {@code "."} or
   * {@code ".."}. See {@link #slashSeparateDateValue} for why each case is excluded.
   */
  public static boolean hasPathBreakingDash(String partitionPath) {
    int tokenStart = 0;
    int length = partitionPath.length();
    for (int i = 0; i <= length; i++) {
      if (i == length || partitionPath.charAt(i) == '-') {
        int tokenLength = i - tokenStart;
        if (tokenLength == 0
            || (tokenLength == 1 && partitionPath.charAt(tokenStart) == '.')
            || (tokenLength == 2 && partitionPath.charAt(tokenStart) == '.' && partitionPath.charAt(tokenStart + 1) == '.')) {
          return true;
        }
        tokenStart = i + 1;
      }
    }
    return false;
  }

  /**
   * Create a date time parser class for TimestampBasedKeyGenerator, passing in any configs needed.
   */
  public static BaseHoodieDateTimeParser createDateTimeParser(TypedProperties props, String parserClass) throws IOException {
    try {
      return (BaseHoodieDateTimeParser) ReflectionUtils.loadClass(parserClass, props);
    } catch (Throwable e) {
      throw new IOException("Could not load date time parser class " + parserClass, e);
    }
  }

  /**
   * Create a key generator class via reflection, passing in any configs needed.
   * <p>
   * This method is for user-defined classes. To create hudi's built-in key generators, please set proper
   * {@link org.apache.hudi.keygen.constant.KeyGeneratorType} conf, and use the relevant factory, see
   * {@link org.apache.hudi.keygen.factory.HoodieAvroKeyGeneratorFactory}.
   */
  public static KeyGenerator createKeyGeneratorByClassName(TypedProperties props) throws IOException {
    KeyGenerator keyGenerator = null;
    String keyGeneratorClass = props.getString(HoodieWriteConfig.KEYGENERATOR_CLASS_NAME.key(), null);
    if (!StringUtils.isNullOrEmpty(keyGeneratorClass)) {
      try {
        keyGenerator = (KeyGenerator) ReflectionUtils.loadClass(keyGeneratorClass, props);
      } catch (Throwable e) {
        throw new IOException("Could not load key generator class " + keyGeneratorClass, e);
      }
    }
    return keyGenerator;
  }

  public static List<String> getRecordKeyFields(TypedProperties props) {
    return getRecordKeyFields(props.getString(KeyGeneratorOptions.RECORDKEY_FIELD_NAME.key(), null));
  }

  public static List<String> getRecordKeyFields(String recordKeys) {
    return getKeyFields(recordKeys);
  }

  public static List<String> getIndexKeyFields(String indexKeys) {
    return getKeyFields(indexKeys);
  }

  private static List<String> getKeyFields(String keys) {
    return Option.ofNullable(keys)
        .map(value -> StringUtils.split(value, ","))
        .orElse(Collections.emptyList());
  }

  /**
   * @param props props of interest.
   * @return true if record keys need to be auto generated. false otherwise.
   */
  public static boolean isAutoGeneratedRecordKeysEnabled(TypedProperties props) {
    return !props.containsKey(KeyGeneratorOptions.RECORDKEY_FIELD_NAME.key())
        || props.getProperty(KeyGeneratorOptions.RECORDKEY_FIELD_NAME.key()).equals(StringUtils.EMPTY_STRING);
    // spark-sql sets record key config to empty string for update, and couple of other statements.
  }

  /**
   * Guidance for a write that keys records on a tracked table whose encoding has not been recorded yet.
   */
  public static String getComplexKeygenEncodingMissingMessage() {
    return "This table uses the complex key generator with a single record key field, but "
        + HoodieTableConfig.COMPLEX_KEYGEN_ENCODING.key() + " is not recorded in hoodie.properties, so the "
        + "writer cannot tell whether the stored _hoodie_record_key values carry the `<field>:` prefix (HUDI-7001). "
        + "The Spark datasource, Spark SQL, Hudi Streamer and the Java write client record it from the table's data "
        + "when ingestion is set up, and so does any table upgrade or downgrade: run one of those first, or set the "
        + "property to FIELD_PREFIXED or VALUE_ONLY to match the stored keys. See "
        + "https://hudi.apache.org/docs/deployment#complex-key-generator.";
  }

  public static String getComplexKeygenErrorMessage(String operation) {
    return "This table uses the complex key generator with a single record "
        + "key field. If the table is written with Hudi 0.14.1, 0.15.0, 1.0.0, 1.0.1, or 1.0.2 "
        + "release before, the table may potentially contain duplicates due to a breaking "
        + "change in the key encoding in the _hoodie_record_key meta field (HUDI-7001) which "
        + "is crucial for upserts. Please take action based on the details on the deployment "
        + "guide (https://hudi.apache.org/docs/deployment#complex-key-generator) "
        + "before resuming the " + operation + " to the this table. If you're certain "
        + "that the table is not affected by the key encoding change, set "
        + "`hoodie.write.complex.keygen.validation.enable=false` to skip this validation.";
  }

  /**
   * Whether a complex key generator with a single record key field prepends the field name to the key.
   *
   * <p>{@link HoodieTableConfig#COMPLEX_KEYGEN_ENCODING} wins whenever it is present in the properties, because
   * it describes what the table's data carries. Otherwise the write table version decides: 9 and above always
   * prefix, 8 and below follow {@code hoodie.write.complex.keygen.new.encoding}.
   */
  public static boolean encodeSingleKeyFieldNameForComplexKeyGen(TypedProperties props) {
    String tableEncoding = ConfigUtils.getStringWithAltKeys(props, HoodieTableConfig.COMPLEX_KEYGEN_ENCODING, StringUtils.EMPTY_STRING);
    if (!StringUtils.isNullOrEmpty(tableEncoding)) {
      return ComplexKeyGenEncoding.fromString(tableEncoding).encodesFieldName();
    }
    int tableVersionCode = ConfigUtils.getIntWithAltKeys(props, WRITE_TABLE_VERSION);
    HoodieTableVersion tableVersion = HoodieTableVersion.fromVersionCode(tableVersionCode);
    return tableVersion.greaterThanOrEquals(HoodieTableVersion.NINE)
        || !ConfigUtils.getBooleanWithAltKeys(props, COMPLEX_KEYGEN_NEW_ENCODING);
  }

  /**
   * Whether the table's record key encoding is tracked by {@link HoodieTableConfig#COMPLEX_KEYGEN_ENCODING}:
   * a complex key generator with a single record key field and a populated {@code _hoodie_record_key}.
   * Without the meta field there is no stored key whose encoding could diverge from the key generator's.
   */
  public static boolean requireComplexKeyGenEncodingTracked(HoodieTableConfig tableConfig) {
    return tableConfig.isComplexKeyGenWithSingleRecordKeyField() && tableConfig.isRecordKeyPopulated();
  }

  /**
   * Cheap pre-check on the write config alone, before any table config is loaded: whether the write may target a
   * table whose encoding is tracked and not yet recorded. A write config that already carries the recorded
   * encoding (Spark merges the table config into the write options), names a non-complex built-in key generator,
   * keys on several fields or does not populate the meta fields cannot need the recording, so callers skip
   * loading the table config for it. A custom key generator class (such as the wrapper Spark SQL configures) is
   * decided by the table's own key generator settings when they are present, and cannot be ruled out otherwise.
   */
  public static boolean mayNeedComplexKeyGenEncodingRecorded(HoodieConfig writeConfig) {
    if (writeConfig.contains(HoodieTableConfig.COMPLEX_KEYGEN_ENCODING)
        || !writeConfig.getBooleanOrDefault(HoodieTableConfig.POPULATE_META_FIELDS)) {
      return false;
    }
    // the write option names the key generator the write instantiates; the type option carries a default, so
    // the class, when given, is what counts
    KeyGeneratorType keyGeneratorType = null;
    if (writeConfig.contains(HoodieWriteConfig.KEYGENERATOR_CLASS_NAME)) {
      keyGeneratorType = KeyGeneratorType.fromClassName(writeConfig.getString(HoodieWriteConfig.KEYGENERATOR_CLASS_NAME));
    } else if (writeConfig.contains(HoodieWriteConfig.KEYGENERATOR_TYPE)) {
      try {
        keyGeneratorType = KeyGeneratorType.valueOf(writeConfig.getString(HoodieWriteConfig.KEYGENERATOR_TYPE).toUpperCase());
      } catch (IllegalArgumentException e) {
        return true;
      }
    }
    if (keyGeneratorType == null || !isBuiltInKeyGenerator(keyGeneratorType)) {
      // a wrapper (Spark SQL) or a custom class hides the table's key generator: the table's own settings, merged
      // into the write options for existing tables, decide; without them the check cannot rule the table out
      String tableKeyGeneratorType = writeConfig.getProps().getProperty(HoodieTableConfig.KEY_GENERATOR_TYPE.key());
      String tableKeyGeneratorClass = writeConfig.getProps().getProperty(HoodieTableConfig.KEY_GENERATOR_CLASS_NAME.key());
      if (tableKeyGeneratorType != null) {
        keyGeneratorType = KeyGeneratorType.valueOf(tableKeyGeneratorType);
      } else if (tableKeyGeneratorClass != null) {
        keyGeneratorType = KeyGeneratorType.fromClassName(tableKeyGeneratorClass);
      } else {
        return keyGeneratorType != null;
      }
    }
    if (keyGeneratorType != KeyGeneratorType.COMPLEX && keyGeneratorType != KeyGeneratorType.COMPLEX_AVRO) {
      return false;
    }
    String recordKeyFields = writeConfig.contains(KeyGeneratorOptions.RECORDKEY_FIELD_NAME)
        ? writeConfig.getString(KeyGeneratorOptions.RECORDKEY_FIELD_NAME)
        : writeConfig.getString(HoodieTableConfig.RECORDKEY_FIELDS);
    return recordKeyFields != null && getRecordKeyFields(recordKeyFields).size() == 1;
  }

  /** Whether the type names the key generator that keys the records itself, rather than wrapping or hiding one. */
  private static boolean isBuiltInKeyGenerator(KeyGeneratorType keyGeneratorType) {
    switch (keyGeneratorType) {
      case USER_PROVIDED:
      case SPARK_SQL:
      case SPARK_SQL_UUID:
      case SPARK_SQL_MERGE_INTO:
        return false;
      default:
        return true;
    }
  }

  /**
   * Records a missing complex key generator encoding before ingestion starts. Engine entry points call this
   * once during setup, before creating record keys. Existing data determines the encoding under the table lock.
   */
  public static void recordComplexKeygenEncodingIfMissing(HoodieTableMetaClient metaClient, HoodieWriteConfig config) {
    if (!requireComplexKeyGenEncodingTracked(metaClient.getTableConfig())
        || metaClient.getTableConfig().getComplexKeyGenEncoding().isPresent()) {
      return;
    }
    try (TransactionManager transactionManager = new TransactionManager(config, metaClient.getStorage())) {
      transactionManager.beginStateChange(Option.empty(), Option.empty());
      try {
        metaClient.reloadTableConfig();
        if (metaClient.getTableConfig().getComplexKeyGenEncoding().isPresent()) {
          return;
        }
        ComplexKeyGenEncoding encoding = resolveComplexKeyGenEncodingForWrite(metaClient, config)
            .orElseThrow(() -> new HoodieException(getComplexKeygenErrorMessage("ingestion")));
        Properties props = new Properties();
        props.setProperty(HoodieTableConfig.COMPLEX_KEYGEN_ENCODING.key(), encoding.name());
        HoodieTableConfig.update(metaClient.getStorage(), metaClient.getMetaPath(), props);
        metaClient.reloadTableConfig();
        log.info("Recorded complex keygen record key encoding {} on table {}", encoding, metaClient.getBasePath());
      } finally {
        transactionManager.endStateChange(Option.empty());
      }
    }
  }

  /**
   * Resolves the record key encoding of a single-field complex key generator table for readers, without
   * modifying the table: the persisted property, otherwise the encoding deduced from the table's data.
   *
   * @return empty when the table does not use a single-field complex key generator, or when its encoding
   * cannot be determined, in which case record-key based file pruning must be skipped
   */
  public static Option<ComplexKeyGenEncoding> resolveComplexKeyGenEncoding(HoodieTableMetaClient metaClient) {
    HoodieTableConfig tableConfig = metaClient.getTableConfig();
    if (!tableConfig.isComplexKeyGenWithSingleRecordKeyField()) {
      return Option.empty();
    }
    if (!tableConfig.isRecordKeyPopulated()) {
      // the keys are regenerated by the key generator, which follows the table version
      return tableConfig.getTableVersion().greaterThanOrEquals(HoodieTableVersion.NINE)
          ? Option.of(ComplexKeyGenEncoding.FIELD_PREFIXED) : Option.empty();
    }
    Option<ComplexKeyGenEncoding> persisted = tableConfig.getComplexKeyGenEncoding();
    return persisted.isPresent() ? persisted : deduceComplexKeyGenEncodingFromData(metaClient);
  }

  /**
   * Resolves the record key encoding a writer must use and persist on a table whose encoding is tracked
   * ({@link #requireComplexKeyGenEncodingTracked}) but not yet recorded: the encoding deduced from the data,
   * otherwise the configured {@code hoodie.write.complex.keygen.new.encoding} when
   * {@code hoodie.write.complex.keygen.validation.enable} is false.
   *
   * @return empty when the encoding cannot be determined and the validation is enabled; the caller fails
   * the operation with {@link #getComplexKeygenErrorMessage}
   */
  public static Option<ComplexKeyGenEncoding> resolveComplexKeyGenEncodingForWrite(HoodieTableMetaClient metaClient,
                                                                                    HoodieWriteConfig config) {
    Option<ComplexKeyGenEncoding> deduced = deduceComplexKeyGenEncodingFromData(metaClient, true);
    if (deduced.isPresent() || config.enableComplexKeygenValidation()) {
      return deduced;
    }
    ComplexKeyGenEncoding configured =
        ComplexKeyGenEncoding.fromUseNewEncoding(config.getBooleanOrDefault(COMPLEX_KEYGEN_NEW_ENCODING));
    log.warn("Could not determine the record key encoding of table {} from its data; recording the configured {} "
            + "because {} is disabled. If the existing keys are not {}, fix {} and rerun, or the records written "
            + "from now on will not match the existing ones.",
        metaClient.getBasePath(), configured, ENABLE_COMPLEX_KEYGEN_VALIDATION.key(), configured,
        COMPLEX_KEYGEN_NEW_ENCODING.key());
    return Option.of(configured);
  }

  /**
   * Deduces the record key encoding of a single-field complex key generator table from the
   * {@code _hoodie_record_key} of a record its most recent commit wrote.
   *
   * @return {@link ComplexKeyGenEncoding#FIELD_PREFIXED} for a table that was never written to, the encoding of a
   * record the most recent commit with a readable data file wrote otherwise, or empty when none of the commits
   * inspected yields a record key, or when the timeline was moved by an unfinished upgrade
   */
  public static Option<ComplexKeyGenEncoding> deduceComplexKeyGenEncodingFromData(HoodieTableMetaClient metaClient) {
    return deduceComplexKeyGenEncodingFromData(metaClient, false);
  }

  /**
   * As {@link #deduceComplexKeyGenEncodingFromData(HoodieTableMetaClient)}; with {@code readRewrittenFiles}, when no
   * ingesting commit yields a record key (e.g. its files were replaced by clustering or compaction and cleaned), the
   * newest record in the files the skipped clustering and compaction commits wrote decides.
   */
  public static Option<ComplexKeyGenEncoding> deduceComplexKeyGenEncodingFromData(HoodieTableMetaClient metaClient,
                                                                                  boolean readRewrittenFiles) {
    String expectedPrefix = metaClient.getTableConfig().getRecordKeyFields().get()[0] + DEFAULT_COLUMN_VALUE_SEPARATOR;
    HoodieTimeline completedTimeline = metaClient.getActiveTimeline().getCommitsTimeline().filterCompletedInstants();
    if (completedTimeline.empty()) {
      if (hasTimelineOfUnfinishedLayoutUpgrade(metaClient)) {
        // The 7 to 8 hop moves the instants into the version 2 timeline before hoodie.properties is rewritten, so a
        // retry after a failed upgrade reads an empty version 1 timeline although the table holds data.
        return Option.empty();
      }
      // Nothing was ever written, so there is no stored key whose encoding could differ from the canonical one.
      return Option.of(ComplexKeyGenEncoding.FIELD_PREFIXED);
    }
    int scanned = 0;
    String newestIngestingInstant = null;
    List<HoodieCommitMetadata> rewritingCommits = new ArrayList<>();
    for (HoodieInstant instant : completedTimeline.getReverseOrderedInstants().collect(Collectors.toList())) {
      if (scanned >= MAX_INSTANTS_SCANNED_FOR_ENCODING) {
        break;
      }
      HoodieCommitMetadata commitMetadata = getCommitMetadata(instant, completedTimeline);
      if (REWRITING_OPERATIONS.contains(commitMetadata.getOperationType())) {
        // clustering and compaction rewrite records other commits keyed, so they say nothing about the last writer
        if (readRewrittenFiles && commitMetadata.getOperationType() != WriteOperationType.LOG_COMPACT
            && rewritingCommits.size() < MAX_INSTANTS_SCANNED_FOR_ENCODING) {
          rewritingCommits.add(commitMetadata);
        }
        continue;
      }
      scanned++;
      if (newestIngestingInstant == null) {
        newestIngestingInstant = instant.requestedTime();
      }
      for (HoodieWriteStat writeStat : inReadingOrder(commitMetadata.getWriteStats())) {
        if (StringUtils.isNullOrEmpty(writeStat.getPath())) {
          continue;
        }
        StoragePath path = new StoragePath(metaClient.getBasePath(), writeStat.getPath());
        Option<String> recordKey = readLatestRecordKey(metaClient, path, instant.requestedTime());
        if (recordKey.isPresent()) {
          return Option.of(encodingOf(metaClient, recordKey.get(), expectedPrefix, path));
        }
      }
    }
    if (!rewritingCommits.isEmpty()) {
      Option<ComplexKeyGenEncoding> encoding =
          deduceFromRewrittenFiles(metaClient, rewritingCommits, newestIngestingInstant, expectedPrefix);
      if (encoding.isPresent()) {
        return encoding;
      }
    }
    log.warn("The most recent {} ingesting commit(s) of table {} yielded no data file with a readable record key, so the "
            + "complex keygen record key encoding cannot be deduced from the data.",
        scanned, metaClient.getBasePath());
    return Option.empty();
  }

  /**
   * Deduces the encoding from the base files clustering and compaction commits wrote. Such a file holds records many
   * commits wrote, keeping their {@code _hoodie_commit_time}, so the record with the greatest commit time across all
   * the files decides; a record of the newest ingesting commit cannot be outdone, so the scan stops there.
   */
  private static Option<ComplexKeyGenEncoding> deduceFromRewrittenFiles(HoodieTableMetaClient metaClient,
                                                                        List<HoodieCommitMetadata> rewritingCommits,
                                                                        String newestIngestingInstant, String expectedPrefix) {
    Pair<String, String> newest = null;
    StoragePath newestPath = null;
    for (HoodieCommitMetadata commitMetadata : rewritingCommits) {
      for (HoodieWriteStat writeStat : commitMetadata.getWriteStats()) {
        if (StringUtils.isNullOrEmpty(writeStat.getPath()) || FSUtils.isLogFile(new StoragePath(writeStat.getPath()))) {
          continue;
        }
        StoragePath path = new StoragePath(metaClient.getBasePath(), writeStat.getPath());
        Option<Pair<String, String>> record = readLatestBaseFileRecord(metaClient, path, newestIngestingInstant);
        if (record.isPresent() && (newest == null
            || compareTimestamps(record.get().getLeft(), GREATER_THAN, newest.getLeft()))) {
          newest = record.get();
          newestPath = path;
          if (newest.getLeft().equals(newestIngestingInstant)) {
            return Option.of(encodingOf(metaClient, newest.getRight(), expectedPrefix, newestPath));
          }
        }
      }
    }
    return newest == null ? Option.empty() : Option.of(encodingOf(metaClient, newest.getRight(), expectedPrefix, newestPath));
  }

  private static ComplexKeyGenEncoding encodingOf(HoodieTableMetaClient metaClient, String recordKey, String expectedPrefix,
                                                  StoragePath path) {
    ComplexKeyGenEncoding encoding = ComplexKeyGenEncoding.fromUseNewEncoding(!recordKey.startsWith(expectedPrefix));
    log.info("Deduced complex keygen record key encoding {} of table {} from {}", encoding, metaClient.getBasePath(), path);
    return encoding;
  }

  /**
   * Puts the table's recorded {@link HoodieTableConfig#COMPLEX_KEYGEN_ENCODING} on the props a key generator is
   * built from, so that it keys records the way the table stores them. Call right before instantiating the key
   * generator, on a copy of the write props.
   */
  public static TypedProperties withComplexKeyGenEncoding(TypedProperties keyGenProps, HoodieTableConfig tableConfig) {
    tableConfig.getComplexKeyGenEncoding().ifPresent(encoding ->
        keyGenProps.setProperty(HoodieTableConfig.COMPLEX_KEYGEN_ENCODING.key(), encoding.name()));
    return keyGenProps;
  }

  /**
   * Whether a table below version 8 already has the version 2 timeline directory, which only the 7 to 8 hop of an
   * upgrade that did not finish creates.
   */
  private static boolean hasTimelineOfUnfinishedLayoutUpgrade(HoodieTableMetaClient metaClient) {
    HoodieTableConfig tableConfig = metaClient.getTableConfig();
    if (tableConfig.getTableVersion().greaterThanOrEquals(HoodieTableVersion.EIGHT)) {
      return false;
    }
    StoragePath timelinePath = new StoragePath(metaClient.getMetaPath(), tableConfig.getStringOrDefault(HoodieTableConfig.TIMELINE_PATH));
    try {
      return metaClient.getStorage().exists(timelinePath);
    } catch (IOException e) {
      throw new HoodieIOException("Failed to check for the timeline directory " + timelinePath, e);
    }
  }

  /**
   * Orders a commit's write stats so the cheapest file to read a record of that commit from comes first: a file the
   * commit created holds only its records, so the first one decides, while a file the commit rewrote may have to be
   * read to its end to find one. Among each kind, smaller files come first.
   */
  private static List<HoodieWriteStat> inReadingOrder(List<HoodieWriteStat> writeStats) {
    List<HoodieWriteStat> ordered = new ArrayList<>(writeStats);
    ordered.sort(Comparator.comparing((HoodieWriteStat writeStat) -> !isNewFile(writeStat))
        .thenComparingLong(HoodieWriteStat::getFileSizeInBytes));
    return ordered;
  }

  private static boolean isNewFile(HoodieWriteStat writeStat) {
    return writeStat.getPrevCommit() == null || HoodieWriteStat.NULL_COMMIT.equals(writeStat.getPrevCommit());
  }

  private static HoodieCommitMetadata getCommitMetadata(HoodieInstant instant, HoodieTimeline timeline) {
    try {
      return TimelineUtils.getCommitMetadata(instant, timeline);
    } catch (IOException e) {
      throw new HoodieIOException("Failed to read the commit metadata of " + instant, e);
    }
  }

  /**
   * Reads the {@code _hoodie_record_key} of a record the given commit wrote, which is keyed the way that commit's
   * writer keys records: in a base file, the record with the greatest {@code _hoodie_commit_time} (a commit that
   * rewrites a file, e.g. one packing inserts into a small file, carries the file's older records with the keys
   * their writers gave them); in a log file, the first record of the data block the commit appended, else of the
   * newest data block. Empty when the file is missing, holds no record, or cannot be read: a single unreadable file
   * must not fail the deduction, which reports an undetermined encoding instead.
   */
  private static Option<String> readLatestRecordKey(HoodieTableMetaClient metaClient, StoragePath path, String instantTime) {
    if (FSUtils.isLogFile(path)) {
      try {
        return metaClient.getStorage().exists(path) ? readRecordKeyFromLogFile(metaClient, path, instantTime) : Option.empty();
      } catch (Exception e) {
        log.warn("Could not read a record key from {} to deduce the complex keygen record key encoding", path, e);
        return Option.empty();
      }
    }
    return readLatestBaseFileRecord(metaClient, path, instantTime).map(Pair::getRight);
  }

  /**
   * Reads the {@code _hoodie_commit_time} and {@code _hoodie_record_key} of the record with the greatest commit time in
   * a base file, stopping early at a record of {@code instantTime}. Empty when the file is missing, holds no record, or
   * cannot be read.
   */
  private static Option<Pair<String, String>> readLatestBaseFileRecord(HoodieTableMetaClient metaClient, StoragePath path,
                                                                       String instantTime) {
    HoodieStorage storage = metaClient.getStorage();
    try {
      if (!storage.exists(path)) {
        return Option.empty();
      }
      try (HoodieFileReader<IndexedRecord> reader = HoodieIOFactory.getIOFactory(storage)
          .getReaderFactory(HoodieRecordType.AVRO).getFileReader(new HoodieConfig(), path)) {
        HoodieSchema fileSchema = reader.getSchema();
        HoodieSchema projection = HoodieSchemaUtils.generateProjectionSchema(fileSchema,
            Arrays.asList(HoodieRecord.COMMIT_TIME_METADATA_FIELD, HoodieRecord.RECORD_KEY_METADATA_FIELD));
        String latestCommitTime = null;
        String latestRecordKey = null;
        try (ClosableIterator<HoodieRecord<IndexedRecord>> records = reader.getRecordIterator(fileSchema, projection)) {
          while (records.hasNext()) {
            IndexedRecord record = records.next().getData();
            Object commitTime = getField(record, HoodieRecord.COMMIT_TIME_METADATA_FIELD);
            Object recordKey = getField(record, HoodieRecord.RECORD_KEY_METADATA_FIELD);
            if (commitTime == null || recordKey == null) {
              continue;
            }
            if (latestCommitTime == null || compareTimestamps(commitTime.toString(), GREATER_THAN, latestCommitTime)) {
              latestCommitTime = commitTime.toString();
              latestRecordKey = recordKey.toString();
            }
            if (latestCommitTime.equals(instantTime)) {
              // nothing in this file is newer than a record of the given commit
              break;
            }
          }
        }
        return latestRecordKey == null ? Option.empty() : Option.of(Pair.of(latestCommitTime, latestRecordKey));
      }
    } catch (Exception e) {
      log.warn("Could not read a record key from {} to deduce the complex keygen record key encoding", path, e);
      return Option.empty();
    }
  }

  private static Object getField(IndexedRecord record, String fieldName) {
    Schema.Field field = record.getSchema().getField(fieldName);
    return field == null ? null : record.get(field.pos());
  }

  private static Option<String> readRecordKeyFromLogFile(HoodieTableMetaClient metaClient, StoragePath path, String instantTime)
      throws IOException {
    HoodieDataBlock chosen = null;
    try (HoodieLogFormat.Reader reader = HoodieLogFormat.newReader(metaClient, new HoodieLogFile(path), null)) {
      while (reader.hasNext()) {
        HoodieLogBlock block = reader.next();
        if (block instanceof HoodieDataBlock) {
          chosen = (HoodieDataBlock) block;
          if (instantTime.equals(block.getLogBlockHeader().get(HoodieLogBlock.HeaderMetadataType.INSTANT_TIME))) {
            break;
          }
        }
      }
      if (chosen == null) {
        return Option.empty();
      }
      try (ClosableIterator<HoodieRecord<Object>> records = chosen.getRecordIterator(HoodieRecordType.AVRO)) {
        return records.hasNext()
            ? Option.ofNullable(records.next().getRecordKey(chosen.getSchema(), HoodieRecord.RECORD_KEY_METADATA_FIELD))
            : Option.empty();
      }
    }
  }

}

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

package org.apache.hudi.common.util;

import org.apache.hudi.common.config.ConfigProperty;
import org.apache.hudi.common.config.HoodieCommonConfig;
import org.apache.hudi.common.config.HoodieConfig;
import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.config.HoodieReaderConfig;
import org.apache.hudi.common.config.PropertiesConfig;
import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.model.HoodiePayloadProps;
import org.apache.hudi.common.model.HoodieRecordPayload;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.exception.HoodieIOException;
import org.apache.hudi.exception.HoodieNotSupportedException;
import org.apache.hudi.exception.TableNotFoundException;
import org.apache.hudi.io.util.FileIOUtils;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StorageConfiguration;
import org.apache.hudi.storage.StoragePath;

import lombok.extern.slf4j.Slf4j;

import javax.annotation.Nullable;

import java.io.ByteArrayInputStream;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.apache.hudi.common.config.HoodieCommonConfig.DISK_MAP_BITCASK_COMPRESSION_ENABLED;
import static org.apache.hudi.common.config.HoodieCommonConfig.SPILLABLE_DISK_MAP_TYPE;
import static org.apache.hudi.common.config.HoodieMemoryConfig.MAX_MEMORY_FOR_MERGE;
import static org.apache.hudi.common.config.HoodieMemoryConfig.SPILLABLE_MAP_BASE_PATH;
import static org.apache.hudi.common.table.HoodieTableConfig.NAME;
import static org.apache.hudi.common.table.HoodieTableConfig.TABLE_CHECKSUM;
import static org.apache.hudi.keygen.constant.KeyGeneratorOptions.KEYGENERATOR_CONSISTENT_LOGICAL_TIMESTAMP_ENABLED;

@Slf4j
public class ConfigUtils {

  public static final String STREAMER_CONFIG_PREFIX = "hoodie.streamer.";
  @Deprecated
  public static final String DELTA_STREAMER_CONFIG_PREFIX = "hoodie.deltastreamer.";
  public static final String SCHEMAPROVIDER_CONFIG_PREFIX = STREAMER_CONFIG_PREFIX + "schemaprovider.";
  @Deprecated
  public static final String OLD_SCHEMAPROVIDER_CONFIG_PREFIX = DELTA_STREAMER_CONFIG_PREFIX + "schemaprovider.";
  /**
   * Config stored in hive serde properties to tell query engine (spark/flink) to
   * read the table as a read-optimized table when this config is true.
   */
  public static final String IS_QUERY_AS_RO_TABLE = "hoodie.query.as.ro.table";

  /**
   * Config stored in hive serde properties to tell query engine (spark) the
   * location to read.
   */
  public static final String TABLE_SERDE_PATH = "path";

  public static final HoodieConfig DEFAULT_HUDI_CONFIG_FOR_READER = new HoodieConfig();

  /**
   * Get ordering field.
   */
  @Nullable
  public static String[] getOrderingFields(Properties properties) {
    String orderField = getOrderingFieldsStr(properties);
    return StringUtils.isNullOrEmpty(orderField) ? null : orderField.split(",");
  }

  /**
   * Get ordering fields as comma separated string.
   */
  @Nullable
  public static String getOrderingFieldsStr(Properties properties) {
    String orderField = getOrderingFieldsStrDuringWrite(properties);
    if (orderField == null && properties.containsKey(HoodiePayloadProps.PAYLOAD_ORDERING_FIELD_PROP_KEY)) {
      orderField = properties.getProperty(HoodiePayloadProps.PAYLOAD_ORDERING_FIELD_PROP_KEY);
    }
    return orderField;
  }

  /**
   * Get ordering fields as comma separated string.
   */
  @Nullable
  public static String getOrderingFieldsStrDuringWrite(Properties properties) {
    String orderField = null;
    if (containsConfigProperty(properties, HoodieTableConfig.ORDERING_FIELDS)) {
      orderField = getStringWithAltKeys(properties, HoodieTableConfig.ORDERING_FIELDS);
    } else if (properties.containsKey("hoodie.datasource.write.precombine.field")) {
      orderField = properties.getProperty("hoodie.datasource.write.precombine.field");
    }
    return orderField;
  }

  /**
   * Get ordering fields as comma separated string.
   */
  @Nullable
  public static String getOrderingFieldsStrDuringWrite(Map<String, String> properties) {
    String orderField = null;
    if (containsConfigProperty(properties, HoodieTableConfig.ORDERING_FIELDS)) {
      orderField = getStringWithAltKeys(properties, HoodieTableConfig.ORDERING_FIELDS);
    } else if (properties.containsKey("hoodie.datasource.write.precombine.field")) {
      orderField = properties.get("hoodie.datasource.write.precombine.field");
    }
    return orderField;
  }

  /**
   * Ensures that ordering field is populated for mergers and legacy payloads.
   *
   * <p> See also {@link #getOrderingFields(Properties)}.
   */
  public static TypedProperties supplementOrderingFields(TypedProperties props, List<String> orderingFields) {
    String orderingFieldsAsString = String.join(",", orderingFields);
    props.putIfAbsent(HoodiePayloadProps.PAYLOAD_ORDERING_FIELD_PROP_KEY, orderingFieldsAsString);
    props.putIfAbsent(HoodieTableConfig.ORDERING_FIELDS.key(), orderingFieldsAsString);
    return props;
  }

  /**
   * Ensures that the prefixed merge properties are populated for mergers.
   */
  public static TypedProperties getMergeProps(TypedProperties props, HoodieTableConfig tableConfig) {
    // Prefer the payload class persisted in the table config, falling back to the reader/write props
    // (e.g. hoodie.datasource.write.payload.class) when the table never persisted it. This keeps the
    // persisted payload authoritative (no query-side shadowing) while pre-v9 delete markers still derive.
    String payloadClass = tableConfig.getPayloadClassIfPresent()
        .orElseGet(() -> HoodieRecordPayload.getPayloadClassNameIfPresent(props)
            .orElseGet(tableConfig::getPayloadClass));
    Map<String, String> mergeProps = tableConfig.getTableMergeProperties(payloadClass);
    if (mergeProps.isEmpty()) {
      return props;
    }
    TypedProperties copied = TypedProperties.copy(props);
    mergeProps.forEach(copied::setProperty);
    return copied;
  }

  /**
   * Get payload class.
   */
  public static String getPayloadClass(Properties props) {
    return HoodieRecordPayload.getPayloadClassName(props);
  }

  /**
   * Check if event time metadata should be tracked.
   */
  public static boolean isTrackingEventTimeWatermark(TypedProperties props) {
    return props.getBoolean("hoodie.write.track.event.time.watermark", false);
  }

  /**
   * Check if per-partition event-time watermarks should be propagated from the upstream
   * Hudi source's commit metadata into the downstream commit. Has no effect unless the
   * upstream table itself was written with watermark tracking enabled.
   */
  public static boolean isPropagatingEventTimeFromUpstream(TypedProperties props) {
    return props.getBoolean("hoodie.write.track.event.time.propagate.from.upstream", false);
  }

  /**
   * Check if logical timestamp should be made consistent.
   */
  public static boolean shouldKeepConsistentLogicalTimestamp(TypedProperties props) {
    return Boolean.parseBoolean(props.getProperty(
        KEYGENERATOR_CONSISTENT_LOGICAL_TIMESTAMP_ENABLED.key(),
        KEYGENERATOR_CONSISTENT_LOGICAL_TIMESTAMP_ENABLED.defaultValue()));
  }

  /**
   * Extract event_time field name from configuration.
   */
  @Nullable
  public static String getEventTimeFieldName(TypedProperties props) {
    return props.getProperty(HoodiePayloadProps.PAYLOAD_EVENT_TIME_FIELD_PROP_KEY);
  }

  public static List<String> split2List(String param) {
    return StringUtils.split(param, ",").stream()
        .map(String::trim).distinct().collect(Collectors.toList());
  }

  /**
   * Convert the key-value config to a map.  The format of the config
   * is a key-value pair just like "k1=v1\nk2=v2\nk3=v3".
   *
   * @param keyValueConfig Key-value configs in properties format, i.e., multiple lines of
   *                       `key=value`.
   * @return A {@link Map} of key-value configs.
   */
  public static Map<String, String> toMap(String keyValueConfig) {
    return toMap(keyValueConfig, "\n");
  }

  /**
   * Convert the key-value config to a map. The format of the config is a key-value pair
   * with defined separator.  For example, if the separator is a comma, the input is
   * "k1=v1,k2=v2,k3=v3".
   *
   * @param keyValueConfig key-value configs in properties format, with defined separator.
   * @param separator      the separator.
   * @return A {@link Map} of key-value configs.
   */
  public static Map<String, String> toMap(String keyValueConfig, String separator) {
    if (StringUtils.isNullOrEmpty(keyValueConfig)) {
      return new HashMap<>();
    }
    String[] keyvalues = keyValueConfig.split(separator);
    Map<String, String> tableProperties = new HashMap<>();
    for (String keyValue : keyvalues) {
      // Handle multiple new lines and lines that contain only spaces after splitting
      if (keyValue.trim().isEmpty()) {
        continue;
      }
      String[] keyValueArray = keyValue.split("=");
      if (keyValueArray.length == 1 || keyValueArray.length == 2) {
        String key = keyValueArray[0].trim();
        String value = keyValueArray.length == 2 ? keyValueArray[1].trim() : "";
        tableProperties.put(key, value);
      } else {
        throw new IllegalArgumentException("Bad key-value config: " + keyValue + ", must be the"
            + " format 'key = value'");
      }
    }
    return tableProperties;
  }

  /**
   * Convert map config to key-value string.The format of the config
   * is a key-value pair just like "k1=v1\nk2=v2\nk3=v3".
   *
   * @param config A {@link Map} of key-value configs.
   * @return Key-value configs in properties format, i.e., multiple lines of `key=value`.
   */
  public static String configToString(Map<String, String> config) {
    if (config == null) {
      return null;
    }
    StringBuilder sb = new StringBuilder();
    for (Map.Entry<String, String> entry : config.entrySet()) {
      if (sb.length() > 0) {
        sb.append("\n");
      }
      sb.append(entry.getKey()).append("=").append(entry.getValue());
    }
    return sb.toString();
  }

  /**
   * Case-insensitive resolution of input enum name to the enum type
   */
  public static <T extends Enum<T>> T resolveEnum(Class<T> enumType,
                                                  String name) {
    T[] enumConstants = enumType.getEnumConstants();
    for (T constant : enumConstants) {
      if (constant.name().equalsIgnoreCase(name)) {
        return constant;
      }
    }

    throw new IllegalArgumentException("No enum constant found " + enumType.getName() + "." + name);
  }

  public static <T extends Enum<T>> String[] enumNames(Class<T> enumType) {
    T[] enumConstants = enumType.getEnumConstants();
    return Arrays.stream(enumConstants).map(Enum::name).toArray(String[]::new);
  }

  /**
   * Strips the prefix from a config key. The prefix is defined by a {@link ConfigProperty}
   * which can have alternatives.  The method strips any matching prefix.
   *
   * @param prop         The config key for stripping
   * @param prefixConfig The prefix.
   * @return An {@link Option} of the config key after stripping, if any prefix matches the key;
   * empty {@link Option} otherwise.
   */
  public static Option<String> stripPrefix(String prop, ConfigProperty<String> prefixConfig) {
    if (prop.startsWith(prefixConfig.key())) {
      return Option.of(String.join("", prop.split(prefixConfig.key())));
    }
    for (String altPrefix : prefixConfig.getAlternatives()) {
      if (prop.startsWith(altPrefix)) {
        return Option.of(String.join("", prop.split(altPrefix)));
      }
    }
    return Option.empty();
  }

  /**
   * Whether the properties contain a config. If any of the key or alternative keys of the
   * {@link ConfigProperty} exists in the properties, this method returns {@code true}.
   *
   * @param props          Configs in {@link Properties}
   * @param configProperty Config to look up.
   * @return {@code true} if exists; {@code false} otherwise.
   */
  public static boolean containsConfigProperty(Properties props,
                                               ConfigProperty<?> configProperty) {
    if (!props.containsKey(configProperty.key())) {
      for (String alternative : configProperty.getAlternatives()) {
        if (props.containsKey(alternative)) {
          return true;
        }
      }
      return false;
    }
    return true;
  }

  /**
   * Whether the properties contain a config. If any of the key or alternative keys of the
   * {@link ConfigProperty} exists in the properties, this method returns {@code true}.
   *
   * @param props          Configs in {@link Map}
   * @param configProperty Config to look up.
   * @return {@code true} if exists; {@code false} otherwise.
   */
  public static boolean containsConfigProperty(Map<String, ?> props,
                                               ConfigProperty<?> configProperty) {
    return containsConfigProperty(props::containsKey, configProperty);
  }

  /**
   * Whether the properties contain a config. If any of the key or alternative keys of the
   * {@link ConfigProperty} exists, this method returns {@code true}.
   *
   * @param keyExistsFn    Function to check if key exists
   * @param configProperty Config to look up.
   * @return {@code true} if exists; {@code false} otherwise.
   */
  public static boolean containsConfigProperty(Function<String, Boolean> keyExistsFn,
                                               ConfigProperty<?> configProperty) {
    if (!keyExistsFn.apply(configProperty.key())) {
      for (String alternative : configProperty.getAlternatives()) {
        if (keyExistsFn.apply(alternative)) {
          return true;
        }
      }
      return false;
    }
    return true;
  }

  /**
   * Validates that config String keys exist in the properties.
   *
   * @param props          Configs in {@link TypedProperties} to validate.
   * @param checkPropNames List of String keys that must exist.
   */
  public static void checkRequiredProperties(TypedProperties props, List<String> checkPropNames) {
    checkPropNames.forEach(prop -> {
      if (!props.containsKey(prop)) {
        throw new HoodieNotSupportedException("Required property " + prop + " is missing");
      }
    });
  }

  /**
   * Validates that all {@link ConfigProperty} configs exist in the properties. For each
   * {@link ConfigProperty} config, if any of the key or alternative keys of the
   * {@link ConfigProperty} exists in the properties, the validation of this config passes.
   *
   * @param props              Configs in {@link TypedProperties} to validate.
   * @param configPropertyList List of {@link ConfigProperty} configs that must exist.
   */
  public static void checkRequiredConfigProperties(TypedProperties props,
                                                   List<ConfigProperty<?>> configPropertyList) {
    configPropertyList.forEach(configProperty -> {
      if (!containsConfigProperty(props, configProperty)) {
        throw new HoodieNotSupportedException("Required property " + configProperty.key() + " is missing");
      }
    });
  }

  /**
   * Gets the raw value for a {@link ConfigProperty} config from properties. The key and
   * alternative keys are used to fetch the config.
   *
   * @param props          Configs in {@link Properties}.
   * @param configProperty {@link ConfigProperty} config to fetch.
   * @return {@link Option} of value if the config exists; empty {@link Option} otherwise.
   */
  public static Option<Object> getRawValueWithAltKeys(Properties props,
                                                      ConfigProperty<?> configProperty) {
    if (props.containsKey(configProperty.key())) {
      return Option.ofNullable(props.get(configProperty.key()));
    }
    for (String alternative : configProperty.getAlternatives()) {
      if (props.containsKey(alternative)) {
        deprecationWarning(alternative, configProperty);
        return Option.ofNullable(props.get(alternative));
      }
    }
    return Option.empty();
  }

  /**
   * Gets the raw value for a {@link ConfigProperty} config using a key mapping function. The key
   * and alternative keys are used to fetch the config. Unlike
   * {@link #getStringWithAltKeys(Function, ConfigProperty)}, this does not fall back to the
   * config's default value when the config is not found.
   *
   * @param keyMapper      Mapper function to map the key to values.
   * @param configProperty {@link ConfigProperty} config to fetch.
   * @return {@link Option} of value if the config exists; empty {@link Option} otherwise.
   */
  public static Option<Object> getRawValueWithAltKeys(Function<String, Object> keyMapper,
                                                      ConfigProperty<?> configProperty) {
    Object value = keyMapper.apply(configProperty.key());
    if (value != null) {
      return Option.of(value);
    }
    for (String alternative : configProperty.getAlternatives()) {
      Object altValue = keyMapper.apply(alternative);
      if (altValue != null) {
        deprecationWarning(alternative, configProperty);
        return Option.of(altValue);
      }
    }
    return Option.empty();
  }

  /**
   * Gets the raw value for a {@link ConfigProperty<T>} config from properties with the option
   * of using default value.
   *
   * @param props           Configs in {@link Properties}.
   * @param configProperty  {@link ConfigProperty} config to fetch.
   * @param useDefaultValue If enabled, uses default value for configProperty.
   * @return raw value of the config.
   * @param <T> type of the value.
   */
  public static <T> T getRawValueWithAltKeys(Properties props, ConfigProperty<T> configProperty, boolean useDefaultValue) {
    Option<T> rawValue = (Option<T>) getRawValueWithAltKeys(props, configProperty);
    if (rawValue.isPresent()) {
      return rawValue.get();
    }
    if (useDefaultValue) {
      return configProperty.defaultValue();
    }
    throw new IllegalArgumentException("Property " + configProperty.key() + " not found");
  }

  /**
   * Gets the String value for a {@link ConfigProperty} config from properties. The key and
   * alternative keys are used to fetch the config. If the config is not found, an
   * {@link IllegalArgumentException} is thrown.
   *
   * @param props          Configs in {@link Properties}.
   * @param configProperty {@link ConfigProperty} config of String type to fetch.
   * @return String value if the config exists.
   */
  public static String getStringWithAltKeys(Properties props,
                                            ConfigProperty<String> configProperty) {
    return getStringWithAltKeys(props, configProperty, false);
  }

  /**
   * Gets the String value for a {@link ConfigProperty} config from properties. The key and
   * alternative keys are used to fetch the config. If using default value, the default value
   * of {@link ConfigProperty} config, if exists, is returned if the config is not found in
   * the properties. If not using default value, if the config is not found, an
   * {@link IllegalArgumentException} is thrown.
   *
   * @param props           Configs in {@link Properties}.
   * @param configProperty  {@link ConfigProperty} config of String type to fetch.
   * @param useDefaultValue Whether to use default value from {@link ConfigProperty}.
   * @return String value if the config exists; otherwise, if the config does not exist and
   * {@code useDefaultValue} is true, returns default String value if there is default value
   * defined in the {@link ConfigProperty} config and {@code null} otherwise.
   */
  public static String getStringWithAltKeys(Properties props,
                                            ConfigProperty<String> configProperty,
                                            boolean useDefaultValue) {
    if (useDefaultValue) {
      return getStringWithAltKeys(
          props, configProperty, configProperty.hasDefaultValue() ? configProperty.defaultValue() : null);
    }
    Option<Object> rawValue = getRawValueWithAltKeys(props, configProperty);
    if (!rawValue.isPresent()) {
      throw new IllegalArgumentException("Property " + configProperty.key() + " not found");
    }
    return rawValue.get().toString();
  }

  /**
   * Gets the String value for a {@link ConfigProperty} config from properties. The key and
   * alternative keys are used to fetch the config. The default value as the input of the method
   * is returned if the config is not found in the properties.
   *
   * @param props          Configs in {@link Properties}.
   * @param configProperty {@link ConfigProperty} config of String type to fetch.
   * @param defaultValue   Default value.
   * @return String value if the config exists; default value otherwise.
   */
  public static String getStringWithAltKeys(Properties props,
                                            ConfigProperty<?> configProperty,
                                            String defaultValue) {
    Option<Object> rawValue = getRawValueWithAltKeys(props, configProperty);
    return rawValue.map(Object::toString).orElse(defaultValue);
  }

  /**
   * Gets the String value for a {@link ConfigProperty} config from a {@link Map}. The key
   * and alternative keys are used to fetch the config. The default value of {@link ConfigProperty}
   * config, if exists, is returned if the config is not found in the properties.
   *
   * @param props          Configs in {@link Map}.
   * @param configProperty {@link ConfigProperty} config to fetch.
   * @return String value if the config exists; default String value if the config does not exist
   * and there is default value defined in the {@link ConfigProperty} config and is convertible to
   * String type; {@code null} otherwise.
   */
  public static <V> String getStringWithAltKeys(Map<String, V> props,
                                                ConfigProperty<?> configProperty) {
    return getStringWithAltKeys(props::get, configProperty);
  }

  /**
   * Gets the String value for a {@link ConfigProperty} config using a key mapping function. The key
   * and alternative keys are used to fetch the config. The default value of {@link ConfigProperty}
   * config, if exists, is returned if the config is not found in the properties.
   *
   * @param keyMapper      Mapper function to map the key to values.
   * @param configProperty {@link ConfigProperty} config to fetch.
   * @return String value if the config exists; default String value if the config does not exist
   * and there is default value defined in the {@link ConfigProperty} config and is convertible to
   * String type; {@code null} otherwise.
   */
  public static String getStringWithAltKeys(Function<String, Object> keyMapper,
                                            ConfigProperty<?> configProperty) {
    Object value = keyMapper.apply(configProperty.key());
    if (value != null) {
      return value.toString();
    }
    for (String alternative : configProperty.getAlternatives()) {
      value = keyMapper.apply(alternative);
      if (value != null) {
        deprecationWarning(alternative, configProperty);
        return value.toString();
      }
    }
    return configProperty.hasDefaultValue() ? configProperty.defaultValue().toString() : null;
  }

  private static void deprecationWarning(String alternative, ConfigProperty<?> configProperty) {
    log.warn("The configuration key '{}' has been deprecated and may be removed in the future."
        + " Please use the new key '{}' instead.", alternative, configProperty.key());
  }

  /**
   * Gets String value from properties with alternative keys.
   *
   * @param props        Configs in {@link TypedProperties}.
   * @param key          String key.
   * @param altKey       Alternative String key.
   * @param defaultValue Default String value.
   * @return String value if the config exists; default value otherwise.
   */
  public static String getStringWithAltKeys(TypedProperties props,
                                            String key, String altKey,
                                            String defaultValue) {
    if (props.containsKey(altKey)) {
      return props.getString(altKey);
    }
    if (props.containsKey(key)) {
      return props.getString(key);
    }
    return defaultValue;
  }

  /**
   * Gets the boolean value for a {@link ConfigProperty} config from properties. The key and
   * alternative keys are used to fetch the config. The default value of {@link ConfigProperty}
   * config, if exists, is returned if the config is not found in the properties.
   *
   * @param props          Configs in {@link Properties}.
   * @param configProperty {@link ConfigProperty} config to fetch.
   * @return boolean value if the config exists; default boolean value if the config does not exist
   * and there is default value defined in the {@link ConfigProperty} config; {@code false} otherwise.
   */
  public static boolean getBooleanWithAltKeys(Properties props,
                                              ConfigProperty<?> configProperty) {
    Option<Object> rawValue = getRawValueWithAltKeys(props, configProperty);
    boolean defaultValue = configProperty.hasDefaultValue() && Boolean.parseBoolean(configProperty.defaultValue().toString());
    return rawValue.map(v -> Boolean.parseBoolean(v.toString())).orElse(defaultValue);
  }

  /**
   * Gets the integer value for a {@link ConfigProperty} config from properties. The key and
   * alternative keys are used to fetch the config. The default value of {@link ConfigProperty}
   * config, if exists, is returned if the config is not found in the properties.
   *
   * @param props          Configs in {@link Properties}.
   * @param configProperty {@link ConfigProperty} config to fetch.
   * @return integer value if the config exists; default integer value if the config does not exist
   * and there is default value defined in the {@link ConfigProperty} config; {@code 0} otherwise.
   */
  public static int getIntWithAltKeys(Properties props,
                                      ConfigProperty<?> configProperty) {
    Option<Object> rawValue = getRawValueWithAltKeys(props, configProperty);
    int defaultValue = configProperty.hasDefaultValue()
        ? Integer.parseInt(configProperty.defaultValue().toString()) : 0;
    return rawValue.map(v -> Integer.parseInt(v.toString())).orElse(defaultValue);
  }

  /**
   * Gets the long value for a {@link ConfigProperty} config from properties. The key and
   * alternative keys are used to fetch the config. The default value of {@link ConfigProperty}
   * config, if exists, is returned if the config is not found in the properties.
   *
   * @param props          Configs in {@link TypedProperties}.
   * @param configProperty {@link ConfigProperty} config to fetch.
   * @return long value if the config exists; default long value if the config does not exist
   * and there is default value defined in the {@link ConfigProperty} config; {@code 0} otherwise.
   */
  public static long getLongWithAltKeys(TypedProperties props,
                                        ConfigProperty<Long> configProperty) {
    Option<Object> rawValue = getRawValueWithAltKeys(props, configProperty);
    long defaultValue = configProperty.hasDefaultValue()
        ? configProperty.defaultValue() : 0L;
    return rawValue.map(v -> Long.parseLong(v.toString())).orElse(defaultValue);
  }

  /**
   * Removes a {@link ConfigProperty} config from properties. This removes all possible keys
   * including the alternatives from the properties.
   *
   * @param props          Configs in {@link TypedProperties}.
   * @param configProperty {@link ConfigProperty} config to remove.
   */
  public static void removeConfigFromProps(TypedProperties props,
                                           ConfigProperty<?> configProperty) {
    props.remove(configProperty.key());
    for (String alternative : configProperty.getAlternatives()) {
      props.remove(alternative);
    }
  }

  /**
   * Returns filtered properties based on the given {@link ConfigProperty} config list to keep.
   *
   * @param props              Configs in {@link TypedProperties}.
   * @param configPropertyList List of {@link ConfigProperty} configs to keep.
   * @return Filtered configs in {@link Map} with {@link ConfigProperty} configs to keep.
   */
  public static Map<String, Object> filterProperties(TypedProperties props,
                                                     List<ConfigProperty<String>> configPropertyList) {
    Set<String> persistedKeys = getAllConfigKeys(configPropertyList);
    return props.entrySet().stream()
        .filter(p -> persistedKeys.contains(String.valueOf(p.getKey())))
        .collect(Collectors.toMap(e -> String.valueOf(e.getKey()), e -> String.valueOf(e.getValue())));
  }

  /**
   * @param configPropertyList List of {@link ConfigProperty} configs to keep.
   * @return all String keys of {@link ConfigProperty} configs.
   */
  public static Set<String> getAllConfigKeys(List<ConfigProperty<String>> configPropertyList) {
    return configPropertyList.stream().flatMap(configProperty -> {
      List<String> keys = new ArrayList<>();
      keys.add(configProperty.key());
      keys.addAll(configProperty.getAlternatives());
      return keys.stream();
    }).collect(Collectors.toSet());
  }

  public static TypedProperties fetchConfigs(
      HoodieStorage storage,
      StoragePath metaPath,
      String propertiesFile,
      String propertiesBackupFile,
      int maxReadRetries,
      int maxReadRetryDelayInMs) throws IOException {
    StoragePath cfgPath = new StoragePath(metaPath, propertiesFile);
    StoragePath backupCfgPath = new StoragePath(metaPath, propertiesBackupFile);
    int readRetryCount = 0;
    boolean found = false;

    TypedProperties props = new TypedProperties();
    while (readRetryCount++ < maxReadRetries) {
      for (StoragePath path : Arrays.asList(cfgPath, backupCfgPath)) {
        // Read the properties and validate that it is a valid file
        try (InputStream is = storage.open(path)) {
          props.clear();
          props.load(is);
          found = true;
          if (props.containsKey(TABLE_CHECKSUM.key())) {
            ValidationUtils.checkArgument(HoodieTableConfig.validateChecksum(props));
          }
          return props;
        } catch (IOException e) {
          if (HoodieExceptionUtil.isPermissionDeniedException(e)) {
            log.error("Permission denied for {} file.", path, e);
            throw new HoodieIOException("Permission denied for " + path + " file path. User does not have read access on the dataset.", e);
          } else {
            log.warn("Could not read properties from {}: {}", path, e);
          }
        } catch (IllegalArgumentException e) {
          log.warn("Invalid properties file {}: {}", path, props);
        }
      }

      // Without a meta folder there is no table, so retrying cannot help.
      if (!found && !isDirectory(storage, metaPath)) {
        throw new TableNotFoundException(metaPath.toString());
      }
      // Failed to read all files so wait before retrying. This can happen in cases of parallel updates to the properties.
      try {
        Thread.sleep(maxReadRetryDelayInMs);
      } catch (InterruptedException e) {
        log.warn("Interrupted while waiting");
      }
    }

    // If we are here then after all retries either no properties file was found or only an invalid file was found.
    if (found) {
      throw new IllegalArgumentException(
          "hoodie.properties file seems invalid. Please check for left over `.updated` files if any, manually copy it to hoodie.properties and retry");
    } else if (!storage.exists(metaPath)) {
      throw new TableNotFoundException(metaPath.toString());
    } else {
      throw new HoodieIOException("Could not load Hoodie properties from " + cfgPath);
    }
  }

  /**
   * Uses {@link HoodieStorage#getPathInfo} rather than {@link HoodieStorage#exists}, which some storages implement
   * as a file check that does not find a folder on an object store.
   */
  private static boolean isDirectory(HoodieStorage storage, StoragePath path) throws IOException {
    try {
      return storage.getPathInfo(path).isDirectory();
    } catch (FileNotFoundException e) {
      return false;
    }
  }

  public static boolean isPropertiesInvalid(TypedProperties props) {
    // For older versions if checksum is not present, table name needs to be present to generate the checksum
    if (!props.containsKey(TABLE_CHECKSUM.key())) {
      return !props.containsKey(NAME.key());
    }

    // If checkSum is present we need to validate
    return !HoodieTableConfig.validateChecksum(props);
  }

  public static void recoverIfNeeded(HoodieStorage storage, StoragePath cfgPath,
                                     StoragePath backupCfgPath) throws IOException {
    boolean needCopy = false;
    if (!storage.exists(cfgPath)) {
      needCopy = true;
    } else {
      TypedProperties props = new TypedProperties();
      try (InputStream in = storage.open(cfgPath)) {
        props.load(in);
        if (isPropertiesInvalid(props)) {
          // the cfg file is invalid
          storage.deleteFile(cfgPath);
          needCopy = true;
        }
      }
    }
    if (needCopy && storage.exists(backupCfgPath)) {
      byte[] bytes = FileIOUtils.readAsByteArray(storage.open(backupCfgPath));
      // check whether existing backup file is valid or not
      try (InputStream backupStream = new ByteArrayInputStream(bytes)) {
        TypedProperties backupProps = new TypedProperties();
        backupProps.load(backupStream);
        if (isPropertiesInvalid(backupProps)) {
          // need to delete the backup as anyway reads will also fail
          // subsequent writes will recover and update
          storage.deleteFile(backupCfgPath);
          log.error("Invalid properties file {}: {}", backupCfgPath, backupProps);
          throw new IOException("Corrupted backup file");
        }
        // copy over from backup
        try (OutputStream out = storage.create(cfgPath, false)) {
          out.write(bytes);
        }
      }
    }
    // regardless, we don't need the backup anymore.
    storage.deleteFile(backupCfgPath);
  }

  public static void upsertProperties(Properties current, Properties updated) {
    updated.forEach((k, v) -> current.setProperty(k.toString(), v.toString()));
  }

  public static void deleteProperties(Properties current, Properties deleted) {
    deleted.forEach((k, v) -> current.remove(k.toString()));
  }

  public static HoodieConfig getReaderConfigs(StorageConfiguration<?> storageConf) {
    HoodieConfig config = new HoodieConfig();
    config.setAll(DEFAULT_HUDI_CONFIG_FOR_READER.getProps());
    return config;
  }

  /**
   * Apply HFile cache configurations from options to a HoodieConfig.
   * This method extracts HFile cache-related settings from the provided options map
   * and applies them to the given HoodieConfig instance.
   *
   * @param options Map of options containing HFile cache configurations
   * @return HoodieConfig with HFile reader configurations
   */
  public static HoodieReaderConfig getHFileCacheConfigs(Map<String, String> options) {
    HoodieReaderConfig config = new HoodieReaderConfig();
    config.setValue(HoodieReaderConfig.HFILE_BLOCK_CACHE_ENABLED,
        getStringWithAltKeys(options, HoodieReaderConfig.HFILE_BLOCK_CACHE_ENABLED));
    config.setValue(HoodieReaderConfig.HFILE_BLOCK_CACHE_SIZE,
        getStringWithAltKeys(options, HoodieReaderConfig.HFILE_BLOCK_CACHE_SIZE));
    config.setValue(HoodieReaderConfig.HFILE_BLOCK_CACHE_TTL_MINUTES,
        getStringWithAltKeys(options, HoodieReaderConfig.HFILE_BLOCK_CACHE_TTL_MINUTES));
    return config;
  }

  public static TypedProperties loadGlobalProperties() {
    return ((PropertiesConfig) ReflectionUtils.loadClass("org.apache.hudi.common.config.DFSPropertiesConfiguration")).getGlobalProperties();
  }

  /**
   * Extract all properties whose keys start with a given prefix.
   * E.g., if the prefix is "a.b.c.", and the props contain:
   * "a.b.c.K1=V1", "a.b.c.K2=V2", "a.b.c.K3=V3".
   * Then the output is:
   * Map(K1->V1, K2->V2, K3->V3).
   */
  public static Map<String, String> extractWithPrefix(TypedProperties props, String prefix) {
    if (props == null || props.isEmpty()) {
      return Collections.emptyMap();
    }

    int prefixLength = prefix.length();
    Map<String, String> mergeProperties = new HashMap<>();
    for (Map.Entry<Object, Object> entry : props.entrySet()) {
      String key = entry.getKey().toString();
      // Early exit if key is shorter than prefix or doesn't start with prefix
      if (key.length() <= prefixLength || !key.startsWith(prefix)) {
        continue;
      }
      // Extract and validate the property key
      String propKey = key.substring(prefixLength).trim();
      if (propKey.isEmpty()) {
        continue;
      }
      // Extract and trim the value
      Object value = entry.getValue();
      String stringValue = (value != null) ? value.toString().trim() : "";
      mergeProperties.put(propKey, stringValue);
    }
    return mergeProperties;
  }

  /**
   * Derive necessary properties for FG reader.
   */
  public static TypedProperties buildFileGroupReaderProperties(HoodieMetadataConfig metadataConfig,
                                                               boolean shouldReuse) {
    HoodieCommonConfig commonConfig = HoodieCommonConfig.newBuilder()
        .fromProperties(metadataConfig.getProps()).build();
    TypedProperties props = new TypedProperties();
    props.setProperty(
        MAX_MEMORY_FOR_MERGE.key(),
        Long.toString(metadataConfig.getMaxReaderMemory()));
    props.setProperty(
        SPILLABLE_MAP_BASE_PATH.key(),
        metadataConfig.getSplliableMapDir());
    props.setProperty(
        SPILLABLE_DISK_MAP_TYPE.key(),
        commonConfig.getSpillableDiskMapType().name());
    props.setProperty(
        DISK_MAP_BITCASK_COMPRESSION_ENABLED.key(),
        Boolean.toString(commonConfig.isBitCaskDiskMapCompressionEnabled()));
    props.setProperty(HoodieReaderConfig.HFILE_BLOCK_CACHE_ENABLED.key(),
        shouldReuse ? "true" : metadataConfig.getStringOrDefault(HoodieReaderConfig.HFILE_BLOCK_CACHE_ENABLED));
    props.setProperty(HoodieReaderConfig.HFILE_BLOCK_CACHE_ENABLED.key(),
        metadataConfig.getStringOrDefault(HoodieReaderConfig.HFILE_BLOCK_CACHE_ENABLED));
    props.setProperty(HoodieReaderConfig.HFILE_BLOCK_CACHE_SIZE.key(),
        metadataConfig.getStringOrDefault(HoodieReaderConfig.HFILE_BLOCK_CACHE_SIZE));
    props.setProperty(HoodieReaderConfig.HFILE_BLOCK_CACHE_TTL_MINUTES.key(),
        metadataConfig.getStringOrDefault(HoodieReaderConfig.HFILE_BLOCK_CACHE_TTL_MINUTES));
    props.setProperty(HoodieMetadataConfig.METADATA_FILE_CACHE_MAX_SIZE_MB.key(),
        metadataConfig.getStringOrDefault(HoodieMetadataConfig.METADATA_FILE_CACHE_MAX_SIZE_MB));
    props.setProperty(HoodieMetadataConfig.BLOOM_FILTER_ENABLE.key(),
        metadataConfig.getStringOrDefault(HoodieMetadataConfig.BLOOM_FILTER_ENABLE));
    return props;
  }
}

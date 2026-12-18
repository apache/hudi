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

package org.apache.hudi.common.schema;

import org.apache.hudi.common.schema.internal.HoodieSchemaException;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.StringUtils;
import org.apache.hudi.common.util.ValidationUtils;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.exception.HoodieAvroSchemaException;
import org.apache.hudi.exception.HoodieIOException;

import lombok.Getter;
import org.apache.avro.JsonProperties;
import org.apache.avro.LogicalType;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;

import java.io.IOException;
import java.io.InputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

import static org.apache.hudi.common.avro.HoodieAvroUtils.createNewSchemaField;

/**
 * Wrapper class for Avro Schema that provides Hudi-specific schema functionality
 * while maintaining binary compatibility with Avro.
 *
 * <p>This class serves as the primary interface for schema operations within Hudi.
 * It encapsulates an Avro Schema and provides a consistent, type-safe API while
 * maintaining full compatibility with existing Avro-based code.</p>
 *
 * <p>Key features:
 * <ul>
 *   <li>Binary compatibility with Avro Schema</li>
 *   <li>Type-safe field access through HoodieSchemaField</li>
 *   <li>Support for all Avro schema types and operations</li>
 *   <li>Consistent error handling using Hudi exceptions</li>
 *   <li>Integration with Hudi's Option type for null safety</li>
 * </ul></p>
 *
 * <p>Usage examples:
 * <pre>{@code
 * // Create from JSON
 * HoodieSchema schema = HoodieSchema.parse(jsonSchemaString);
 *
 * // Create primitive schemas
 * HoodieSchema stringSchema = HoodieSchema.create(HoodieSchemaType.STRING);
 *
 * // Access schema properties
 * HoodieSchemaType type = schema.getType();
 * List<HoodieSchemaField> fields = schema.getFields();
 * Option<HoodieSchemaField> field = schema.getField("fieldName");
 *
 * // Convert back to Avro for compatibility
 * Schema avroSchema = schema.getAvroSchema();
 * }</pre></p>
 *
 * @since 1.2.0
 */
@Getter
public class HoodieSchema implements Serializable {
  private static final long serialVersionUID = 1L;

  /**
   * Constant representing a null JSON value, equivalent to JsonProperties.NULL_VALUE.
   * This provides compatibility with Avro's JsonProperties while maintaining Hudi's API.
   */
  public static final Object NULL_VALUE = JsonProperties.NULL_VALUE;
  public static final HoodieSchema NULL_SCHEMA = HoodieSchema.create(HoodieSchemaType.NULL);
  /**
   * Constant to use when attaching type metadata to external schema systems like Spark's StructType.
   * Stores a parameterized type string for custom Hudi logical types such as VECTOR, BLOB, and VARIANT.
   * Examples: "VECTOR(128)", "VECTOR(512, DOUBLE)", "BLOB", "VARIANT".
   */
  public static final String TYPE_METADATA_FIELD = "hudi_type";

  /**
   * The Avro logical type name used for Variant schemas.
   */
  public static final String VARIANT_TYPE_NAME = VariantLogicalType.VARIANT_LOGICAL_TYPE_NAME;

  /**
   * Parses a type descriptor string for custom Hudi logical types such as VECTOR, BLOB, and VARIANT.
   * Examples: "VECTOR(128)", "VECTOR(512, DOUBLE)", "BLOB", "VARIANT".
   * Throws for non-custom logical type names.
   */
  public static HoodieSchema parseTypeDescriptor(String descriptor) {
    Pair<HoodieSchemaType, List<String>> parsedDescriptor = tokenizeTypeDescriptor(descriptor);
    HoodieSchemaType type = parsedDescriptor.getLeft();
    List<String> params = parsedDescriptor.getRight();
    switch (type) {
      case VECTOR:
        if (params.isEmpty()) {
          throw new IllegalArgumentException("VECTOR type descriptor must include a dimension parameter");
        }
        if (params.size() > 3) {
          throw new IllegalArgumentException(
              "VECTOR type descriptor supports at most 3 parameters: dimension, optional element type, and optional storage backing");
        }
        int dimension;
        try {
          dimension = Integer.parseInt(params.get(0));
        } catch (NumberFormatException e) {
          throw new IllegalArgumentException("Invalid VECTOR dimension: " + params.get(0), e);
        }
        Vector.VectorElementType elementType = params.size() > 1
            ? Vector.VectorElementType.fromString(params.get(1))
            : Vector.VectorElementType.FLOAT;
        Vector.StorageBacking backing = params.size() > 2
            ? Vector.StorageBacking.fromString(params.get(2))
            : Vector.StorageBacking.FIXED_BYTES;
        return createVector(dimension, elementType, backing);
      case BLOB:
        if (!params.isEmpty()) {
          throw new IllegalArgumentException(
              "BLOB type descriptor does not support parameters, got: " + params);
        }
        return createBlob();
      case VARIANT:
        if (!params.isEmpty()) {
          throw new IllegalArgumentException(
              "VARIANT type descriptor does not support parameters, got: " + params);
        }
        return createVariant();
      default:
        throw new IllegalArgumentException(
            "parseTypeDescriptor only supports custom logical types, got: " + type);
    }
  }

  private static Pair<HoodieSchemaType, List<String>> tokenizeTypeDescriptor(String descriptor) {
    ValidationUtils.checkArgument(descriptor != null && !descriptor.trim().isEmpty(),
        "Type descriptor cannot be null or empty");
    int parenStart = descriptor.indexOf('(');
    String typeName;
    List<String> params;
    if (parenStart == -1) {
      typeName = descriptor.trim();
      params = Collections.emptyList();
    } else {
      if (!descriptor.endsWith(")")) {
        throw new IllegalArgumentException("Malformed type descriptor, missing closing ')': " + descriptor);
      }
      typeName = descriptor.substring(0, parenStart).trim();
      String paramStr = descriptor.substring(parenStart + 1, descriptor.length() - 1).trim();
      if (paramStr.isEmpty()) {
        params = Collections.emptyList();
      } else {
        params = Arrays.stream(paramStr.split(","))
            .map(String::trim)
            .collect(Collectors.toList());
      }
    }
    HoodieSchemaType type;
    try {
      type = HoodieSchemaType.valueOf(typeName.toUpperCase(Locale.ROOT));
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException("Unknown Hudi schema type: " + typeName, e);
    }
    if (!CUSTOM_LOGICAL_TYPES.contains(type)) {
      throw new IllegalArgumentException(
          "parseTypeDescriptor only supports custom logical types, got: " + type);
    }
    return Pair.of(type, params);
  }

  private static final Set<HoodieSchemaType> CUSTOM_LOGICAL_TYPES =
      EnumSet.of(HoodieSchemaType.VECTOR, HoodieSchemaType.BLOB, HoodieSchemaType.VARIANT);

  /**
   * Constants for Parquet-style accessor patterns used in nested MAP and ARRAY navigation.
   * These patterns are specifically used for column stats generation and differ from
   * InternalSchema constants which are used in schema evolution contexts.
   */
  private static final String ARRAY_LIST = "list";
  private static final String ARRAY_ELEMENT = "element";
  private static final String MAP_KEY_VALUE = "key_value";
  private static final String MAP_KEY = "key";
  private static final String MAP_VALUE = "value";

  private static final String ARRAY_LIST_ELEMENT = ARRAY_LIST + "." + ARRAY_ELEMENT;
  private static final String MAP_KEY_VALUE_KEY = MAP_KEY_VALUE + "." + MAP_KEY;
  private static final String MAP_KEY_VALUE_VALUE = MAP_KEY_VALUE + "." + MAP_VALUE;

  public static final String PARQUET_ARRAY_SPARK = ".array";
  public static final String PARQUET_ARRAY_AVRO = "." + ARRAY_LIST_ELEMENT;

  /**
   * Base-file footer metadata key under which VECTOR column names and type descriptors
   * are recorded. The value is a comma-separated list of {@code colName:VECTOR(dim[,elemType])}
   * entries, e.g. {@code "embedding:VECTOR(128),tags:VECTOR(64,INT8)"}.
   *
   * <p>Stored as file-level key-value metadata (Parquet footer, Lance schema metadata)
   * so that any reader can identify vector columns without needing the Hudi schema store.
   */
  public static final String VECTOR_COLUMNS_METADATA_KEY = "hoodie.vector.columns";

  /**
   * Serializes a name-to-Vector map into the comma-separated
   * {@code colName:VECTOR(dim[,elemType])} format used for {@link #VECTOR_COLUMNS_METADATA_KEY}.
   *
   * <p>This is the single canonical serializer — all format-specific code (Parquet, Lance)
   * should build the map from their respective schema representation and delegate here.
   *
   * @param vectorColumns ordered map of field name to Vector descriptor (iteration order is preserved)
   * @return comma-separated descriptor list, or empty string if the map is null or empty
   */
  public static String serializeVectorColumnsMetadata(java.util.Map<String, Vector> vectorColumns) {
    if (vectorColumns == null || vectorColumns.isEmpty()) {
      return "";
    }
    StringBuilder sb = new StringBuilder();
    for (java.util.Map.Entry<String, Vector> entry : vectorColumns.entrySet()) {
      if (sb.length() > 0) {
        sb.append(',');
      }
      sb.append(entry.getKey()).append(':').append(entry.getValue().toTypeDescriptor());
    }
    return sb.toString();
  }

  /**
   * Builds the value string for {@link #VECTOR_COLUMNS_METADATA_KEY} from a {@link HoodieSchema}.
   *
   * @param schema a HoodieSchema of type RECORD (or null)
   * @return comma-separated {@code colName:VECTOR(dim[,elemType])} entries, or empty string
   *         if the schema is null or has no VECTOR columns
   * @see #serializeVectorColumnsMetadata(java.util.Map)
   */
  public static String buildVectorColumnsMetadataValue(HoodieSchema schema) {
    if (schema == null || schema.isSchemaNull()) {
      return "";
    }
    LinkedHashMap<String, Vector> vectorColumns = new LinkedHashMap<>();
    for (HoodieSchemaField field : schema.getFields()) {
      HoodieSchema fieldSchema = field.schema().getNonNullType();
      if (fieldSchema.getType() == HoodieSchemaType.VECTOR) {
        vectorColumns.put(field.name(), (Vector) fieldSchema);
      }
    }
    return serializeVectorColumnsMetadata(vectorColumns);
  }

  /**
   * Parses the comma-separated {@link #VECTOR_COLUMNS_METADATA_KEY} footer value and
   * returns the set of vector column field names. Commas inside parentheses (e.g. inside
   * the VECTOR descriptor {@code VECTOR(128, DOUBLE)}) are not treated as separators.
   *
   * @param footerValue raw value from the file footer, or null / empty
   * @return set of field names (preserves insertion order), or empty set if input is null / empty
   */
  public static Set<String> parseVectorColumnNames(String footerValue) {
    LinkedHashSet<String> names = new LinkedHashSet<>();
    // Split on top-level commas only so the comma inside a VECTOR(dim, elemType) descriptor is
    // not mistaken for a column separator.
    for (String entry : StringUtils.splitTopLevelCommas(footerValue)) {
      int colon = entry.indexOf(':');
      if (colon > 0) {
        names.add(entry.substring(0, colon).trim());
      }
    }
    return names;
  }

  private Schema avroSchema;
  private HoodieSchemaType type;
  // interned instances are shared across threads, so the lazily built caches use a benign racy
  // single-check (see getFields()/getFieldMap()): lock-free volatile reads, and volatile gives
  // safe publication of the immutable, deterministic result
  private transient volatile List<HoodieSchemaField> fields;
  private transient volatile Map<String, HoodieSchemaField> fieldMap;

  // Register the Variant logical type with Avro
  static {
    LogicalTypes.register(VariantLogicalType.VARIANT_LOGICAL_TYPE_NAME, new VariantLogicalTypeFactory());
    LogicalTypes.register(BlobLogicalType.BLOB_LOGICAL_TYPE_NAME, new BlobLogicalTypeFactory());
    LogicalTypes.register(VectorLogicalType.VECTOR_LOGICAL_TYPE_NAME, new VectorLogicalTypeFactory());
  }

  /**
   * Creates a new HoodieSchema wrapping the given Avro schema.
   *
   * @param avroSchema the Avro schema to wrap, cannot be null
   * @throws IllegalArgumentException if avroSchema is null
   */
  private HoodieSchema(Schema avroSchema) {
    this(avroSchema, null);
  }

  /**
   * Creates a new HoodieSchema with the given Avro schema and fields.
   * @param avroSchema the Avro schema to wrap, cannot be null
   * @param fields the list of HoodieSchemaField objects, can be null
   * @throws IllegalArgumentException if avroSchema is null
   */
  private HoodieSchema(Schema avroSchema, List<HoodieSchemaField> fields) {
    ValidationUtils.checkArgument(avroSchema != null, "Avro schema cannot be null");
    this.avroSchema = avroSchema;
    Schema.Type avroType = avroSchema.getType();
    ValidationUtils.checkState(avroType != null, "Avro schema type cannot be null");
    this.type = HoodieSchemaType.fromAvro(avroSchema);
    this.fields = fields != null ? Collections.unmodifiableList(fields) : null;
  }

  /**
   * Factory method to create HoodieSchema from an Avro schema.
   *
   * @param avroSchema the Avro schema to wrap
   * @return new HoodieSchema instance
   */
  public static HoodieSchema fromAvroSchema(Schema avroSchema) {
    if (avroSchema == null) {
      return null;
    }
    LogicalType logicalType = avroSchema.getLogicalType();
    if (logicalType != null) {
      if (logicalType instanceof LogicalTypes.Decimal) {
        return new HoodieSchema.Decimal(avroSchema);
      } else if (logicalType instanceof LogicalTypes.TimeMillis || logicalType instanceof LogicalTypes.TimeMicros) {
        return new HoodieSchema.Time(avroSchema);
      } else if (logicalType instanceof LogicalTypes.TimestampMillis || logicalType instanceof LogicalTypes.TimestampMicros
          || logicalType instanceof LogicalTypes.LocalTimestampMillis || logicalType instanceof LogicalTypes.LocalTimestampMicros) {
        return new HoodieSchema.Timestamp(avroSchema);
      } else if (logicalType == VariantLogicalType.variant()) {
        return new HoodieSchema.Variant(avroSchema);
      } else if (logicalType == BlobLogicalType.blob()) {
        return new HoodieSchema.Blob(avroSchema);
      } else if (logicalType instanceof VectorLogicalType) {
        return new HoodieSchema.Vector(avroSchema);
      }
    }
    return new HoodieSchema(avroSchema);
  }

  /**
   * Parses a JSON schema string and returns the corresponding HoodieSchema.
   *
   * @param jsonSchema the JSON schema string to parse
   * @return parsed HoodieSchema
   * @throws HoodieAvroSchemaException if the schema string is invalid
   */
  public static HoodieSchema parse(String jsonSchema) {
    return new HoodieSchema.Parser().parse(jsonSchema);
  }

  /**
   * Parses a JSON schema string and returns the corresponding HoodieSchema allowing validateDefaults to be configured
   */
  public static HoodieSchema parse(String jsonSchema, boolean validateDefaults) {
    return new HoodieSchema.Parser(validateDefaults).parse(jsonSchema);
  }

  /**
   * Parses an InputStream and returns the corresponding HoodieSchema.
   *
   * @param inputStream the InputStream to parse
   * @return parsed HoodieSchema
   * @throws HoodieAvroSchemaException if the schema string is invalid
   */
  public static HoodieSchema parse(InputStream inputStream) {
    return new HoodieSchema.Parser().parse(inputStream);
  }

  /**
   * Creates a schema for the specified primitive type.
   *
   * @param type the primitive schema type
   * @return new HoodieSchema for the primitive type
   * @throws IllegalArgumentException if type is not a primitive type
   */
  public static HoodieSchema create(HoodieSchemaType type) {
    ValidationUtils.checkArgument(type != null, "Schema type cannot be null");
    ValidationUtils.checkArgument(type.isPrimitive(), () -> "Only primitive types are supported: " + type);
    ValidationUtils.checkArgument(type != HoodieSchemaType.DECIMAL, () -> "Decimal precision and scale must be specified");
    ValidationUtils.checkArgument(type != HoodieSchemaType.TIME, () -> "Time precision must be specified");
    ValidationUtils.checkArgument(type != HoodieSchemaType.TIMESTAMP, () -> "Timestamp precision must be specified");
    if (type == HoodieSchemaType.DATE) {
      return createDate();
    } else if (type == HoodieSchemaType.UUID) {
      return createUUID();
    }

    Schema.Type avroType = type.toAvroType();
    ValidationUtils.checkState(avroType != null, "Converted Avro type cannot be null");

    Schema avroSchema = Schema.create(avroType);
    return new HoodieSchema(avroSchema);
  }

  /**
   * Creates a nullable schema for the specified primitive type.
   * @param type the primitive schema type
   * @return new HoodieSchema representing a nullable version of the primitive type
   */
  public static HoodieSchema createNullable(HoodieSchemaType type) {
    HoodieSchema nonNullSchema = create(type);
    return createNullable(nonNullSchema);
  }

  /**
   * Creates a nullable schema (union of null and the specified schema).
   *
   * @param schema the schema to make nullable
   * @return new HoodieSchema representing a nullable version of the input schema
   */
  public static HoodieSchema createNullable(HoodieSchema schema) {
    ValidationUtils.checkArgument(schema != null, "Schema cannot be null");

    Schema inputAvroSchema = schema.avroSchema;
    ValidationUtils.checkState(inputAvroSchema != null, "Input schema's Avro schema cannot be null");

    if (schema.getType() == HoodieSchemaType.UNION) {
      // Already a union, check if it contains null
      List<HoodieSchema> unionTypes = schema.getTypes();
      boolean hasNull = unionTypes.stream().anyMatch(s -> s.getType() == HoodieSchemaType.NULL);

      if (hasNull) {
        return schema; // Already nullable
      }

      // Add null to existing union
      List<HoodieSchema> newUnionTypes = new ArrayList<>(unionTypes.size() + 1);
      newUnionTypes.add(NULL_SCHEMA);
      newUnionTypes.addAll(unionTypes);
      return HoodieSchema.createUnion(newUnionTypes);
    } else {
      // Create new union with null
      List<HoodieSchema> unionTypes = new ArrayList<>(2);
      unionTypes.add(NULL_SCHEMA);
      unionTypes.add(schema);
      return HoodieSchema.createUnion(unionTypes);
    }
  }

  /**
   * Creates an array schema with the specified element schema.
   *
   * @param elementSchema the schema for array elements
   * @return new HoodieSchema representing an array
   */
  public static HoodieSchema createArray(HoodieSchema elementSchema) {
    ValidationUtils.checkArgument(elementSchema != null, "Element schema cannot be null");

    if (elementSchema.getNonNullType().getType() == HoodieSchemaType.VECTOR) {
      throw new HoodieSchemaException(
          "VECTOR type is not supported as an array element. VECTOR columns must be top-level fields.");
    }

    Schema elementAvroSchema = elementSchema.avroSchema;
    ValidationUtils.checkState(elementAvroSchema != null, "Element schema's Avro schema cannot be null");

    Schema arraySchema = Schema.createArray(elementAvroSchema);
    return new HoodieSchema(arraySchema);
  }

  /**
   * Creates a map schema with the specified value schema.
   *
   * @param valueSchema the schema for map values
   * @return new HoodieSchema representing a map
   */
  public static HoodieSchema createMap(HoodieSchema valueSchema) {
    ValidationUtils.checkArgument(valueSchema != null, "Value schema cannot be null");

    if (valueSchema.getNonNullType().getType() == HoodieSchemaType.VECTOR) {
      throw new HoodieSchemaException(
          "VECTOR type is not supported as a map value. VECTOR columns must be top-level fields.");
    }

    Schema valueAvroSchema = valueSchema.avroSchema;
    ValidationUtils.checkState(valueAvroSchema != null, "Value schema's Avro schema cannot be null");

    Schema mapSchema = Schema.createMap(valueAvroSchema);
    return new HoodieSchema(mapSchema);
  }

  /**
   * Creates a record schema with the specified properties.
   *
   * @param name      the record name
   * @param namespace the namespace (can be null)
   * @param doc       the documentation (can be null)
   * @param fields    the list of fields
   * @return new HoodieSchema representing a record
   */
  public static HoodieSchema createRecord(String name, String namespace, String doc, List<HoodieSchemaField> fields) {
    return createRecord(name, doc, namespace, false, fields);
  }

  /**
   * Creates a record schema with the specified properties, including error flag.
   *
   * @param name      the record name
   * @param doc       the documentation (can be null)
   * @param namespace the namespace (can be null)
   * @param isError   whether this is an error record
   * @param fields    the list of fields
   * @return new HoodieSchema representing a record
   */
  public static HoodieSchema createRecord(String name, String doc, String namespace, boolean isError, List<HoodieSchemaField> fields) {
    ValidationUtils.checkArgument(name != null && !name.isEmpty(), "Record name cannot be null or empty");
    ValidationUtils.checkArgument(fields != null, "Fields cannot be null");

    validateNoVectorInNestedRecord(fields, false);

    // Convert HoodieSchemaFields to Avro Fields
    List<Schema.Field> avroFields = fields.stream()
        .map(HoodieSchemaField::getAvroField)
        .collect(Collectors.toList());

    Schema recordSchema = Schema.createRecord(name, doc, namespace, isError);
    recordSchema.setFields(avroFields);
    return new HoodieSchema(recordSchema, fields);
  }

  /**
   * Verifies that no VECTOR fields appear inside nested RECORD types. Top-level VECTOR fields
   * (direct fields of the record being created) are allowed; VECTOR inside a child struct is not.
   *
   * @param fields the fields to validate
   * @param nested true when validating inside a child RECORD (VECTOR throws); false at the top level (VECTOR is allowed)
   * @throws HoodieSchemaException if any field (at any depth) is a VECTOR type
   */
  private static void validateNoVectorInNestedRecord(List<HoodieSchemaField> fields, boolean nested) {
    for (HoodieSchemaField field : fields) {
      HoodieSchema nonNull = field.schema().getNonNullType();
      if (nested && nonNull.getType() == HoodieSchemaType.VECTOR) {
        throw new HoodieSchemaException(
            "VECTOR column '" + field.name() + "' must be a top-level field. "
                + "Nested VECTOR columns (inside STRUCT, ARRAY, or MAP) are not supported.");
      }
      if (nonNull.getType() == HoodieSchemaType.RECORD) {
        validateNoVectorInNestedRecord(nonNull.getFields(), true);
      }
    }
  }

  /**
   * Creates a union schema from multiple schemas.
   *
   * @param schemas the schemas to include in the union
   * @return new HoodieSchema representing the union
   */
  public static HoodieSchema createUnion(List<HoodieSchema> schemas) {
    ValidationUtils.checkArgument(schemas != null && !schemas.isEmpty(), "Union schemas cannot be null or empty");

    List<Schema> avroSchemas = schemas.stream()
        .map(HoodieSchema::getAvroSchema)
        .collect(Collectors.toList());

    Schema unionSchema = Schema.createUnion(avroSchemas);
    return new HoodieSchema(unionSchema);
  }

  /**
   * Creates a union schema from multiple schemas (varargs version).
   *
   * @param schemas the schemas to include in the union
   * @return new HoodieSchema representing the union
   */
  public static HoodieSchema createUnion(HoodieSchema... schemas) {
    ValidationUtils.checkArgument(schemas != null && schemas.length > 0, "Union schemas cannot be null or empty");
    return createUnion(Arrays.asList(schemas));
  }

  /**
   * Creates an enum schema with the specified properties.
   *
   * @param name      the enum name
   * @param namespace the namespace (can be null)
   * @param doc       the documentation (can be null)
   * @param symbols   the list of enum symbols
   * @return new HoodieSchema representing an enum
   */
  public static HoodieSchema createEnum(String name, String namespace, String doc, List<String> symbols) {
    ValidationUtils.checkArgument(name != null && !name.isEmpty(), "Enum name cannot be null or empty");
    ValidationUtils.checkArgument(symbols != null && !symbols.isEmpty(), "Enum symbols cannot be null or empty");

    Schema enumSchema = Schema.createEnum(name, doc, namespace, symbols);
    return new HoodieSchema(enumSchema);
  }

  /**
   * Creates a fixed schema with the specified properties.
   *
   * @param name      the fixed type name
   * @param namespace the namespace (can be null)
   * @param doc       the documentation (can be null)
   * @param size      the size in bytes
   * @return new HoodieSchema representing a fixed type
   */
  public static HoodieSchema createFixed(String name, String namespace, String doc, int size) {
    ValidationUtils.checkArgument(name != null && !name.isEmpty(), "Fixed name cannot be null or empty");
    ValidationUtils.checkArgument(size > 0, "Fixed size must be positive: " + size);

    Schema fixedSchema = Schema.createFixed(name, doc, namespace, size);
    return new HoodieSchema(fixedSchema);
  }

  /**
   * Creates a decimal schema backed by a fixed size byte array with the specified properties.
   * @param name      the fixed type name
   * @param namespace the namespace (can be null)
   * @param doc       the documentation (can be null)
   * @param precision the precision of the decimal value
   * @param scale     the scale of the decimal value
   * @param fixedSize the size in bytes
   * @return a new HoodieSchema representing a decimal type
   */
  public static HoodieSchema createDecimal(String name, String namespace, String doc, int precision, int scale, int fixedSize) {
    ValidationUtils.checkArgument(name != null && !name.isEmpty(), "Decimal name cannot be null or empty");
    ValidationUtils.checkArgument(precision > 0, () -> "Decimal precision must be positive: " + precision);
    ValidationUtils.checkArgument(scale >= 0, () -> "Decimal scale cannot be negative: " + scale);
    ValidationUtils.checkArgument(scale <= precision, () -> "Decimal scale cannot be greater than precision: " + scale + " > " + precision);

    Schema decimalSchema = Schema.createFixed(name, doc, namespace, fixedSize);
    LogicalTypes.decimal(precision, scale).addToSchema(decimalSchema);
    return new HoodieSchema.Decimal(decimalSchema);
  }

  /**
   * Creates a decimal schema with the specified precision and scale.
   * @param precision the precision of the decimal value
   * @param scale     the scale of the decimal value
   * @return a new HoodieSchema representing a decimal type
   */
  /**
   * Minimum number of bytes a two's-complement unscaled value needs for a decimal of the given precision;
   * the width Spark and parquet-mr use for a fixed-length decimal.
   */
  public static int minBytesForDecimalPrecision(int precision) {
    int numBytes = 1;
    while (Math.pow(2.0, 8 * numBytes - 1) < Math.pow(10.0, precision)) {
      numBytes += 1;
    }
    return numBytes;
  }

  public static HoodieSchema createDecimal(int precision, int scale) {
    ValidationUtils.checkArgument(precision > 0, () -> "Decimal precision must be positive: " + precision);
    ValidationUtils.checkArgument(scale >= 0, () -> "Decimal scale cannot be negative: " + scale);
    ValidationUtils.checkArgument(scale <= precision, () -> "Decimal scale cannot be greater than precision: " + scale + " > " + precision);

    Schema decimalSchema = Schema.create(Schema.Type.BYTES);
    LogicalTypes.decimal(precision, scale).addToSchema(decimalSchema);
    return new HoodieSchema.Decimal(decimalSchema);
  }

  /**
   * Creates a timestamp with milliseconds precision that is adjusted to UTC.
   * @return a new HoodieSchema representing a timestamp
   */
  public static HoodieSchema createTimestampMillis() {
    Schema timestampSchema = Schema.create(Schema.Type.LONG);
    LogicalTypes.timestampMillis().addToSchema(timestampSchema);
    return new HoodieSchema.Timestamp(timestampSchema);
  }

  /**
   * Creates a timestamp with microseconds precision that is adjusted to UTC.
   * @return a new HoodieSchema representing a timestamp
   */
  public static HoodieSchema createTimestampMicros() {
    Schema timestampSchema = Schema.create(Schema.Type.LONG);
    LogicalTypes.timestampMicros().addToSchema(timestampSchema);
    return new HoodieSchema.Timestamp(timestampSchema);
  }

  /**
   * Creates a local timestamp with milliseconds precision (no timezone adjustment).
   * @return a new HoodieSchema representing a local timestamp
   */
  public static HoodieSchema createLocalTimestampMillis() {
    Schema localTimestampSchema = Schema.create(Schema.Type.LONG);
    LogicalTypes.localTimestampMillis().addToSchema(localTimestampSchema);
    return new HoodieSchema.Timestamp(localTimestampSchema);
  }

  /**
   * Creates a local timestamp with microseconds precision (no timezone adjustment).
   * @return a new HoodieSchema representing a local timestamp
   */
  public static HoodieSchema createLocalTimestampMicros() {
    Schema localTimestampSchema = Schema.create(Schema.Type.LONG);
    LogicalTypes.localTimestampMicros().addToSchema(localTimestampSchema);
    return new HoodieSchema.Timestamp(localTimestampSchema);
  }

  /**
   * Creates a schema representing a time of day with milliseconds precision.
   * @return a new HoodieSchema representing time of day
   */
  public static HoodieSchema createTimeMillis() {
    Schema timeSchema = Schema.create(Schema.Type.INT);
    LogicalTypes.timeMillis().addToSchema(timeSchema);
    return new HoodieSchema.Time(timeSchema);
  }

  /**
   * Creates a schema representing a time of day with microseconds precision.
   * @return a new HoodieSchema representing time of day
   */
  public static HoodieSchema createTimeMicros() {
    Schema timeSchema = Schema.create(Schema.Type.LONG);
    LogicalTypes.timeMicros().addToSchema(timeSchema);
    return new HoodieSchema.Time(timeSchema);
  }

  /**
   * Creates a schema representing a date.
   * @return a new HoodieSchema representing a date
   */
  public static HoodieSchema createDate() {
    Schema dateSchema = Schema.create(Schema.Type.INT);
    LogicalTypes.date().addToSchema(dateSchema);
    return new HoodieSchema(dateSchema);
  }

  /**
   * Creates a schema representing a random generated universally unique identifier.
   * @return a new HoodieSchema representing a UUID
   */
  public static HoodieSchema createUUID() {
    Schema uuidSchema = Schema.create(Schema.Type.STRING);
    LogicalTypes.uuid().addToSchema(uuidSchema);
    return new HoodieSchema(uuidSchema);
  }

  /**
   * Creates an unshredded Variant schema.
   * Unshredded variants have both metadata and value fields as required (non-nullable) binary fields.
   *
   * @return a new HoodieSchema.Variant representing an unshredded variant
   */
  public static HoodieSchema.Variant createVariant() {
    return createVariant(null, null, null);
  }

  /**
   * Creates an unshredded Variant schema with the specified name and namespace.
   *
   * @param name      the variant record name (can be null, defaults to "variant")
   * @param namespace the namespace (can be null)
   * @param doc       the documentation (can be null)
   * @return a new HoodieSchema.Variant representing an unshredded variant
   */
  public static HoodieSchema.Variant createVariant(String name, String namespace, String doc) {
    String variantName = (name != null && !name.isEmpty()) ? name : VariantLogicalType.VARIANT_LOGICAL_TYPE_NAME;

    // Create metadata field (required bytes)
    HoodieSchemaField metadataField = HoodieSchemaField.of(
        Variant.VARIANT_METADATA_FIELD,
        HoodieSchema.create(HoodieSchemaType.BYTES),
        "Variant metadata component",
        null
    );

    // Create value field (required bytes)
    HoodieSchemaField valueField = HoodieSchemaField.of(
        Variant.VARIANT_VALUE_FIELD,
        HoodieSchema.create(HoodieSchemaType.BYTES),
        "Variant value component",
        null
    );

    // Field order is (metadata, value) to match the Parquet spec and Iceberg convention.
    // Fields are accessed by name, not position.
    List<HoodieSchemaField> fields = Arrays.asList(metadataField, valueField);

    Schema recordSchema = Schema.createRecord(variantName, doc, namespace, false);
    List<Schema.Field> avroFields = fields.stream()
        .map(HoodieSchemaField::getAvroField)
        .collect(Collectors.toList());
    recordSchema.setFields(avroFields);

    // Add Variant logical type
    VariantLogicalType.variant().addToSchema(recordSchema);

    return new HoodieSchema.Variant(recordSchema);
  }

  /**
   * Creates a shredded Variant schema with an optional typed_value field.
   * Shredded variants have metadata (required), value (optional/nullable), and typed_value (optional) fields.
   *
   * @param typedValueSchema the schema for the typed_value field (can be null if typed_value is not needed)
   * @return a new HoodieSchema.Variant representing a shredded variant
   */
  public static HoodieSchema.Variant createVariantShredded(HoodieSchema typedValueSchema) {
    return createVariantShredded(null, null, null, typedValueSchema);
  }

  /**
   * Creates a shredded Variant schema with the specified name, namespace, and typed_value field.
   *
   * @param name             the variant record name (can be null, defaults to "variant")
   * @param namespace        the namespace (can be null)
   * @param doc              the documentation (can be null)
   * @param typedValueSchema the schema for the typed_value field (can be null if typed_value is not needed)
   * @return a new HoodieSchema.Variant representing a shredded variant
   */
  public static HoodieSchema.Variant createVariantShredded(String name, String namespace, String doc, HoodieSchema typedValueSchema) {
    ValidationUtils.checkArgument(typedValueSchema == null || !typedValueSchema.containsBlobType(), "Typed value cannot be or contain a BLOB type");
    String variantName = (name != null && !name.isEmpty()) ? name : VariantLogicalType.VARIANT_LOGICAL_TYPE_NAME;

    List<HoodieSchemaField> fields = new ArrayList<>();

    // Field order is (metadata, value) to match the Parquet spec and Iceberg convention.
    // Fields are accessed by name, not position.
    // Create metadata field first (required bytes)
    fields.add(HoodieSchemaField.of(
        Variant.VARIANT_METADATA_FIELD,
        HoodieSchema.create(HoodieSchemaType.BYTES),
        "Variant metadata component",
        null
    ));

    // Create value field second (nullable bytes for shredded)
    fields.add(HoodieSchemaField.of(
        Variant.VARIANT_VALUE_FIELD,
        HoodieSchema.createNullable(HoodieSchemaType.BYTES),
        "Variant value component",
        NULL_VALUE
    ));

    // Add typed_value field if provided. The shredding spec makes typed_value OPTIONAL: a row
    // whose value does not match the shredding schema (a scalar or array under an object schema,
    // a JSON null) leaves typed_value null and carries everything in the value residual. A
    // required typed_value makes such rows unwritable on the Avro path (parquet-avro throws
    // "Null-value for required field: typed_value"); the Spark row writer already writes it
    // optional.
    if (typedValueSchema != null) {
      HoodieSchema nullableTypedValue = typedValueSchema.isNullable()
          ? typedValueSchema
          : HoodieSchema.createNullable(typedValueSchema);
      fields.add(HoodieSchemaField.of(
          Variant.VARIANT_TYPED_VALUE_FIELD,
          nullableTypedValue,
          "Typed value for shredded variant",
          NULL_VALUE
      ));
    }

    Schema recordSchema = Schema.createRecord(variantName, doc, namespace, false);
    List<Schema.Field> avroFields = fields.stream()
        .map(HoodieSchemaField::getAvroField)
        .collect(Collectors.toList());
    recordSchema.setFields(avroFields);

    // Add Variant logical type
    VariantLogicalType.variant().addToSchema(recordSchema);

    return new HoodieSchema.Variant(recordSchema);
  }

  public static HoodieSchema.Blob createBlob() {
    return new HoodieSchema.Blob(Blob.DEFAULT_NAME);
  }

  /**
   * Creates Vector schema with default name and specified dimension.
   * Defaults to {@link Vector.VectorElementType#FLOAT} element type.
   *
   * <p>The generated FIXED type name encodes dimension and element type (e.g., {@code vector_float_128})
   * to avoid Avro name collisions when multiple vector columns exist in the same record.</p>
   *
   * @param dimension vector dimension (must be > 0)
   * @return new HoodieSchema.Vector
   */
  public static HoodieSchema.Vector createVector(int dimension) {
    return createVector(dimension, Vector.VectorElementType.FLOAT);
  }

  /**
   * Creates Vector schema with custom name and dimension.
   * Defaults to {@link Vector.VectorElementType#FLOAT} element type.
   *
   * @param name FIXED type name (must not be null or empty)
   * @param dimension vector dimension (must be > 0)
   * @return new HoodieSchema.Vector
   */
  public static HoodieSchema.Vector createVector(String name, int dimension) {
    return createVector(name, dimension, Vector.VectorElementType.FLOAT);
  }

  /**
   * Creates Vector schema with custom dimension and element type.
   *
   * <p>The generated FIXED type name encodes dimension and element type (e.g., {@code vector_double_256})
   * to avoid Avro name collisions when multiple vector columns exist in the same record.</p>
   *
   * @param dimension vector dimension (must be > 0)
   * @param elementType element type (use {@link Vector.VectorElementType#FLOAT} or {@link Vector.VectorElementType#DOUBLE})
   * @return new HoodieSchema.Vector
   */
  public static HoodieSchema.Vector createVector(int dimension, Vector.VectorElementType elementType) {
    return createVector(dimension, elementType, Vector.StorageBacking.FIXED_BYTES);
  }

  /**
   * Creates Vector schema with custom dimension, element type, and storage backing.
   *
   * @param dimension vector dimension (must be > 0)
   * @param elementType element type
   * @param storageBacking physical storage format
   * @return new HoodieSchema.Vector
   */
  public static HoodieSchema.Vector createVector(int dimension, Vector.VectorElementType elementType,
                                                  Vector.StorageBacking storageBacking) {
    String vectorName = Vector.DEFAULT_NAME + "_" + elementType.name().toLowerCase() + "_" + dimension;
    return createVector(vectorName, dimension, elementType, storageBacking);
  }

  /**
   * Creates Vector schema with custom name, dimension, and element type.
   * Defaults to {@link Vector.StorageBacking#FIXED_BYTES}.
   *
   * @param name FIXED type name (must not be null or empty)
   * @param dimension vector dimension (must be > 0)
   * @param elementType element type
   * @return new HoodieSchema.Vector
   */
  public static HoodieSchema.Vector createVector(String name, int dimension, Vector.VectorElementType elementType) {
    return createVector(name, dimension, elementType, Vector.StorageBacking.FIXED_BYTES);
  }

  /**
   * Creates Vector schema with custom name, dimension, element type, and storage backing.
   *
   * @param name FIXED type name (must not be null or empty)
   * @param dimension vector dimension (must be > 0)
   * @param elementType element type
   * @param storageBacking physical storage format
   * @return new HoodieSchema.Vector
   */
  public static HoodieSchema.Vector createVector(String name, int dimension, Vector.VectorElementType elementType,
                                                  Vector.StorageBacking storageBacking) {
    ValidationUtils.checkArgument(name != null && !name.isEmpty(),
        () -> "Vector name must not be null or empty");
    Schema vectorSchema = Vector.createSchema(name, dimension, elementType, storageBacking);
    return new HoodieSchema.Vector(vectorSchema);
  }

  /**
   * Creates a shredded field struct per the Parquet variant shredding spec. The returned struct contains two nullable fields:
   * <ul>
   *   <li>{@code value}: nullable bytes (fallback binary representation)</li>
   *   <li>{@code typed_value}: nullable type (the typed representation)</li>
   * </ul>
   *
   * <p>Example output structure:
   * <pre>
   *   fieldName: struct
   *     |-- value: binary (nullable)
   *     |-- typed_value: &lt;fieldType&gt; (nullable)
   * </pre></p>
   *
   * <p>The record is named after the shredded field, so a caller that generates it from a user
   * schema has to put it in a namespace it owns, and one strictly below the variant's own. With a
   * null namespace the struct's full name is the bare field name, which collides with a
   * user-declared record type of that name; in the variant's own namespace a field spelled
   * {@code typed_value} or {@code <column>_variant} collides with the generated records that sit
   * there. Either collision breaks {@code Schema.toString()} -- what gets stamped into the parquet
   * footer: on avro 1.11 it throws "Can't redefine" at file open, and on avro 1.12 it emits the
   * second definition as a bare reference to the first, i.e. writes a footer schema that parses
   * back into something else. {@link #createVariantShreddedObject} therefore passes the full name
   * of the enclosing {@code typed_value} record. A null namespace is fine for a caller with
   * nothing to give -- a struct built standalone, as tests do, has no surrounding schema for the
   * bare name to collide with; anything generating structs into a user schema owes them one.
   *
   * @param fieldName the name for the record (used as the Avro record name)
   * @param namespace the namespace of the generated record (null only for a struct built
   *                  standalone, with no surrounding schema, per above)
   * @param fieldType the schema for the typed_value within this field
   * @return a new HoodieSchema representing the shredded field struct
   */
  public static HoodieSchema createShreddedFieldStruct(String fieldName, String namespace, HoodieSchema fieldType) {
    ValidationUtils.checkArgument(fieldName != null && !fieldName.isEmpty(), "Field name cannot be null or empty");
    ValidationUtils.checkArgument(fieldType != null, "Field type cannot be null");
    List<HoodieSchemaField> fields = Arrays.asList(
        HoodieSchemaField.of(
            Variant.VARIANT_VALUE_FIELD,
            HoodieSchema.createNullable(HoodieSchemaType.BYTES),
            "Fallback binary representation",
            NULL_VALUE
        ),
        HoodieSchemaField.of(
            Variant.VARIANT_TYPED_VALUE_FIELD,
            HoodieSchema.createNullable(fieldType),
            "Typed value representation",
            NULL_VALUE
        )
    );
    return HoodieSchema.createRecord(fieldName, namespace, null, fields);
  }

  /**
   * Creates a shredded Variant schema for an object type following the Parquet variant shredding spec. Each field in shreddedFields is wrapped in a struct with
   * {@code {value: nullable binary, typed_value: nullable type}}.
   *
   * <p>Example usage:
   * <pre>{@code
   * Map<String, HoodieSchema> fields = new LinkedHashMap<>();
   * fields.put("a", HoodieSchema.create(HoodieSchemaType.INT));
   * fields.put("b", HoodieSchema.create(HoodieSchemaType.STRING));
   * fields.put("c", HoodieSchema.createDecimal(15, 1));
   * HoodieSchema.Variant variant = HoodieSchema.createVariantShreddedObject("v_variant", "com.example.rec", null, fields);
   * }</pre></p>
   *
   * <p>Produces the following structure:
   * <pre>
   * variant
   *  |-- value: binary (nullable)
   *  |-- metadata: binary
   *  |-- typed_value: struct
   *  |    |-- a: struct (nullable)
   *  |    |    |-- value: binary (nullable)
   *  |    |    |-- typed_value: integer (nullable)
   *  |    |-- b: struct (nullable)
   *  |    |    |-- value: binary (nullable)
   *  |    |    |-- typed_value: string (nullable)
   *  |    |-- c: struct (nullable)
   *  |    |    |-- value: binary (nullable)
   *  |    |    |-- typed_value: decimal(15,1) (nullable)
   * </pre></p>
   *
   * <p>There is deliberately no overload without a namespace: the variant record, its
   * {@code typed_value} record and every per-field struct are named records, and a null namespace
   * puts them all at the bare names {@code variant}, {@code typed_value} and the field names, where
   * two differently shredded variants in one schema, or a user record type spelled like a DDL
   * field, collide; see {@link #createShreddedFieldStruct(String, String, HoodieSchema)} for what
   * a collision costs. A null namespace is fine only for a variant built standalone, with no
   * surrounding schema, as tests do; a caller generating into a user schema owes it one, and the
   * one production caller ({@code VariantSchemaUtils.applyForcedShredding}) does.
   *
   * @param name           the variant record name (can be null, defaults to "variant")
   * @param namespace      the namespace of the variant record and its {@code typed_value} record; the per-field
   *                       structs go one level below, under {@code <namespace>.typed_value} (null only for a
   *                       standalone variant, per above)
   * @param doc            the documentation (can be null)
   * @param shreddedFields Map of field names to their typed value schemas. Use LinkedHashMap for ordered fields.
   * @return a new HoodieSchema.Variant with properly nested typed_value
   */
  public static HoodieSchema.Variant createVariantShreddedObject(
      String name, String namespace, String doc, Map<String, HoodieSchema> shreddedFields) {
    ValidationUtils.checkArgument(shreddedFields != null && !shreddedFields.isEmpty(),
        "Shredded fields cannot be null or empty");

    // Build typed_value fields, each wrapped in the spec-compliant {value, typed_value} struct
    List<HoodieSchemaField> typedValueFields = new ArrayList<>();
    for (Map.Entry<String, HoodieSchema> entry : shreddedFields.entrySet()) {
      // The field structs go one level below the variant, under the typed_value record that holds
      // them, so their full name is <namespace>.typed_value.<field>. Their names come from the
      // DDL/inferred field names, which are free to match a user-declared record type in the table
      // schema -- and equally free to be spelled "typed_value" or "<column>_variant", the names of
      // the two records generated in the variant's own namespace. The extra level clears the field
      // structs of all three; see createShreddedFieldStruct for what a collision costs. It does
      // not cover the two generated records themselves, which own <namespace>.typed_value and
      // <namespace>.<column>_variant outright: a user record type declared with either full name
      // still collides. Accepted -- the only caller generating from a user schema
      // (VariantSchemaUtils.applyForcedShredding, behind a test-only config) puts them under
      // hoodie.variant.forced.<enclosing record>, so reaching that residual means declaring a
      // record type inside a Hudi-owned namespace.
      HoodieSchema fieldStruct = createShreddedFieldStruct(
          entry.getKey(),
          namespace == null ? null : namespace + "." + Variant.VARIANT_TYPED_VALUE_FIELD,
          entry.getValue());
      typedValueFields.add(HoodieSchemaField.of(
          entry.getKey(),
          HoodieSchema.createNullable(fieldStruct),
          null,
          NULL_VALUE
      ));
    }

    HoodieSchema typedValueSchema = HoodieSchema.createRecord(
        Variant.VARIANT_TYPED_VALUE_FIELD, namespace, null, typedValueFields);
    return createVariantShredded(name, namespace, doc, typedValueSchema);
  }

  /**
   * Returns the Hudi schema version information.
   *
   * @return version string of the Hudi schema system
   */
  public static String getHudiSchemaVersion() {
    Package pkg = HoodieSchema.class.getPackage();
    String version = pkg != null ? pkg.getImplementationVersion() : null;
    return version != null ? version : "unknown";
  }

  /**
   * Returns the type of this schema.
   *
   * @return the schema type
   */
  public HoodieSchemaType getType() {
    return type;
  }

  /**
   * Returns the name of the schema if a record, otherwise it returns the name of the type.
   *
   * @return the schema name
   */
  public String getName() {
    if (avroSchema.getLogicalType() != null) {
      return type.name().toLowerCase(Locale.ENGLISH);
    }
    return avroSchema.getName();
  }

  /**
   * Returns the namespace of this schema, if it has one.
   *
   * @return Option containing the schema namespace, or Option.empty() if none
   */
  public Option<String> getNamespace() {
    return Option.ofNullable(avroSchema.getNamespace());
  }

  /**
   * Returns the full name of this schema (namespace + name) if a record, or the type name otherwise.
   *
   * @return The full schema name, or name of the type if not a record
   */
  public String getFullName() {
    return avroSchema.getFullName();
  }

  /**
   * Returns the documentation string for this schema, if any.
   *
   * @return Option containing the documentation, or Option.empty() if none
   */
  public Option<String> getDoc() {
    return Option.ofNullable(avroSchema.getDoc());
  }

  /**
   * Checks if this schema type supports field access.
   * Only RECORD and VARIANT types can have fields.
   *
   * @return true if this type can have fields (RECORD or VARIANT)
   */
  public boolean hasFields() {
    return type == HoodieSchemaType.RECORD || type == HoodieSchemaType.VARIANT || type == HoodieSchemaType.BLOB;
  }

  /**
   * Returns the fields of this record or variant schema.
   *
   * @return list of HoodieSchemaField objects
   * @throws IllegalStateException if this schema type does not support fields
   */
  public List<HoodieSchemaField> getFields() {
    if (!hasFields()) {
      throw new IllegalStateException("Cannot get fields from schema type: " + type);
    }
    // Benign race: the result is an immutable, deterministic view of avroSchema's fields, so concurrent
    // callers may each build it once but converge on equal lists; the volatile field makes publication safe.
    if (fields == null) {
      fields = Collections.unmodifiableList(avroSchema.getFields().stream().map(HoodieSchemaField::new).collect(Collectors.toList()));
    }
    return fields;
  }

  /**
   * Sets the fields for this record or variant schema.
   *
   * @param fields the list of fields to set
   * @throws IllegalStateException if this schema type does not support fields
   */
  public void setFields(List<HoodieSchemaField> fields) {
    if (!hasFields()) {
      throw new IllegalStateException("Cannot set fields on schema type: " + type);
    }
    ValidationUtils.checkArgument(fields != null, "Fields cannot be null");

    List<Schema.Field> avroFields = fields.stream()
        .map(HoodieSchemaField::getAvroField)
        .collect(Collectors.toList());

    avroSchema.setFields(avroFields);
  }

  /**
   * Returns the field with the specified name.
   *
   * @param name the field name to look up
   * @return Option containing the field, or Option.empty() if not found
   * @throws IllegalStateException if this schema type does not support fields
   */
  public Option<HoodieSchemaField> getField(String name) {
    if (!hasFields()) {
      throw new IllegalStateException("Cannot get field from schema type: " + type);
    }

    ValidationUtils.checkArgument(name != null && !name.isEmpty(), "Field name cannot be null or empty");

    return Option.ofNullable(getFieldMap().get(name));
  }

  private Map<String, HoodieSchemaField> getFieldMap() {
    // Benign race, same rationale as getFields(): deterministic immutable result, volatile for safe publication.
    if (fieldMap == null) {
      fieldMap = Collections.unmodifiableMap(getFields().stream()
          .collect(Collectors.toMap(HoodieSchemaField::name, field -> field)));
    }
    return fieldMap;
  }

  /**
   * Returns the element schema for array types.
   *
   * @return the element schema
   * @throws IllegalStateException if this is not an array schema
   */
  public HoodieSchema getElementType() {
    if (type != HoodieSchemaType.ARRAY) {
      throw new IllegalStateException("Cannot get element type from non-array schema: " + type);
    }

    return HoodieSchema.fromAvroSchema(avroSchema.getElementType());
  }

  /**
   * Returns the key schema for map types.
   *
   * @return the key schema
   * @throws IllegalStateException if this is not a map schema
   */
  public HoodieSchema getKeyType() {
    if (type != HoodieSchemaType.MAP) {
      throw new IllegalStateException("Cannot get key type from non-map schema: " + type);
    }

    return new HoodieSchema(Schema.create(Schema.Type.STRING));
  }

  /**
   * Returns the value schema for map types.
   *
   * @return the value schema
   * @throws IllegalStateException if this is not a map schema
   */
  public HoodieSchema getValueType() {
    if (type != HoodieSchemaType.MAP) {
      throw new IllegalStateException("Cannot get value type from non-map schema: " + type);
    }

    return HoodieSchema.fromAvroSchema(avroSchema.getValueType());
  }

  /**
   * Returns the schemas in a union type.
   *
   * @return list of schemas in the union
   * @throws IllegalStateException if this is not a union schema
   */
  public List<HoodieSchema> getTypes() {
    if (type != HoodieSchemaType.UNION) {
      throw new IllegalStateException("Cannot get types from non-union schema: " + type);
    }

    return avroSchema.getTypes().stream()
        .map(HoodieSchema::fromAvroSchema)
        .collect(Collectors.toList());
  }

  /**
   * Returns the size of a fixed schema.
   *
   * @return the fixed size in bytes
   * @throws IllegalStateException if this is not a fixed schema
   */
  public int getFixedSize() {
    if (type != HoodieSchemaType.FIXED) {
      throw new IllegalStateException("Cannot get fixed size from non-fixed schema: " + type);
    }

    return avroSchema.getFixedSize();
  }

  /**
   * Returns the symbols for an enum schema.
   *
   * @return list of enum symbols
   * @throws IllegalStateException if this is not an enum schema
   */
  public List<String> getEnumSymbols() {
    if (type != HoodieSchemaType.ENUM) {
      throw new IllegalStateException("Cannot get symbols from non-enum schema: " + type);
    }

    return new ArrayList<>(avroSchema.getEnumSymbols());
  }

  /**
   * Returns custom properties attached to this schema.
   *
   * @return map of custom properties
   */
  public Map<String, Object> getObjectProps() {
    return avroSchema.getObjectProps();
  }

  /**
   * Returns the value of a custom property.
   *
   * @param key the property key
   * @return the property value, or null if not found
   */
  public Object getProp(String key) {
    return avroSchema.getObjectProp(key);
  }

  /**
   * Adds a custom property to this schema.
   *
   * @param key   the property key
   * @param value the property value
   */
  public void addProp(String key, Object value) {
    ValidationUtils.checkArgument(key != null && !key.isEmpty(), "Property key cannot be null or empty");
    avroSchema.addProp(key, value);
  }

  /**
   * Checks if this is an error record schema.
   *
   * @return true if this is an error record
   * @throws IllegalStateException if this is not a record schema
   */
  public boolean isError() {
    if (type != HoodieSchemaType.RECORD) {
      throw new IllegalStateException("Cannot check error flag on non-record schema: " + type);
    }
    return avroSchema.isError();
  }

  /**
   * Checks if this schema is nullable (union containing null).
   *
   * @return true if the schema is nullable
   */
  public boolean isNullable() {
    if (type != HoodieSchemaType.UNION) {
      return false;
    }

    return avroSchema.getTypes().stream()
        .anyMatch(schema -> schema.getType() == Schema.Type.NULL);
  }

  public boolean isSchemaNull() {
    return type == null || type == HoodieSchemaType.NULL;
  }

  /**
   * Whether this is a union other than the nullable wrapper of a single type: two or more non-null
   * branches ({@code [A, B]}, {@code ["null", A, B]}), a lone branch with no null ({@code [T]}), or null
   * alone ({@code ["null"]}). {@link #getNonNullType()} cannot reduce such a union to one non-null type,
   * so walkers that need one check this before recursing on it.
   *
   * @return true if this is a union with anything other than exactly one null and one non-null branch
   */
  public boolean isComplexUnion() {
    return type == HoodieSchemaType.UNION && !(avroSchema.getTypes().size() == 2 && isNullable());
  }

  /**
   * Strips the null branch from a union. {@code ["null", T]} (in either order) yields {@code T}. A union
   * with two or more non-null branches yields a union of just those branches (this schema itself when
   * there was no null branch to strip), so the result can still be a UNION. A lone-branch union
   * {@code [T]} is returned as-is, still a UNION. {@code ["null"]} has nothing left once the null is
   * stripped and throws. Callers that need one non-null type out of a union check
   * {@link #isComplexUnion()} first: recursing on this result without it never terminates. Non-union
   * schemas are returned as-is.
   *
   * @return the non-null schema from a nullable union, a union of the non-null branches, or this schema
   * @throws IllegalArgumentException if this is the union {@code ["null"]}
   */
  public HoodieSchema getNonNullType() {
    if (type != HoodieSchemaType.UNION) {
      return this;
    }

    List<HoodieSchema> types = getTypes();
    if (types.size() == 2) {
      if (types.get(0).getType() == HoodieSchemaType.NULL) {
        return types.get(1);
      } else if (types.get(1).getType() == HoodieSchemaType.NULL) {
        return types.get(0);
      } else {
        // This is a non-null union of types
        return this;
      }
    }
    List<HoodieSchema> nonNullTypes = new ArrayList<>(types.size() - 1);
    for (int i = 0; i < types.size(); i++) {
      HoodieSchema schema = types.get(i);
      if (schema.getType() != HoodieSchemaType.NULL) {
        if (i == types.size() - 1 && nonNullTypes.size() == types.size() - 1) {
          // Last type and all previous were non-null, return original schema
          return this;
        }
        nonNullTypes.add(schema);
      }
    }
    return HoodieSchema.createUnion(nonNullTypes);
  }

  /**
   * Recursively checks whether this schema is or contains a BLOB type at any nesting depth,
   * descending through arrays, maps, unions and record fields. Unlike {@link #isBlobField()},
   * this also finds BLOBs nested inside records.
   */
  public boolean containsBlobType() {
    if (getType() == HoodieSchemaType.BLOB) {
      return true;
    } else if (getType() == HoodieSchemaType.ARRAY) {
      return getElementType().containsBlobType();
    } else if (getType() == HoodieSchemaType.MAP) {
      return getValueType().containsBlobType();
    } else if (getType() == HoodieSchemaType.UNION) {
      return getTypes().stream().anyMatch(HoodieSchema::containsBlobType);
    } else if (hasFields()) {
      return getFields().stream().anyMatch(field -> field.schema().containsBlobType());
    }
    return false;
  }

  /**
   * A convenience method to check if the current field represents a blob type.
   * This checks if the current schema is a BLOB or if it is an ARRAY or MAP whose element or value type is a BLOB, respectively.
   * It does not check for BLOB types nested within unions or record fields.
   * @return true if the current schema is a BLOB or an ARRAY/MAP of BLOBs, false otherwise
   */
  public boolean isBlobField() {
    HoodieSchema nonNullSchema = getNonNullType();
    HoodieSchemaType nonNullSchemaType = nonNullSchema.getType();
    return nonNullSchemaType == HoodieSchemaType.BLOB
        || (nonNullSchemaType == HoodieSchemaType.ARRAY && nonNullSchema.getElementType().getNonNullType().getType() == HoodieSchemaType.BLOB)
        || (nonNullSchemaType == HoodieSchemaType.MAP && nonNullSchema.getValueType().getNonNullType().getType() == HoodieSchemaType.BLOB);
  }

  /**
   * Gets a nested field using dot notation, supporting Parquet-style array/map accessors.
   *
   * <p>Supports nested field access using dot notation including MAP and ARRAY types
   * using Parquet-style accessor patterns:</p>
   *
   * <ul>
   *   <li><b>RECORD types:</b> Standard dot notation (e.g., {@code "user.profile.name"})</li>
   *   <li><b>ARRAY types:</b> Use {@code ".list.element"} to access array elements
   *       <ul>
   *         <li>Example: {@code "items.list.element"} accesses element schema of array</li>
   *         <li>Example: {@code "items.list.element.id"} accesses nested field within array elements</li>
   *       </ul>
   *   </li>
   *   <li><b>MAP types:</b> Use {@code ".key_value.key"} or {@code ".key_value.value"} to access map components
   *       <ul>
   *         <li>Example: {@code "metadata.key_value.key"} accesses map keys (always STRING)</li>
   *         <li>Example: {@code "metadata.key_value.value"} accesses map value schema</li>
   *         <li>Example: {@code "nested_map.key_value.value.field"} accesses nested field within map values</li>
   *       </ul>
   *   </li>
   * </ul>
   *
   * <p>Note: Spark Parquet files may use {@code ".array"} format instead of {@code ".list.element"}.
   * This translation is handled at the Parquet reading level in ParquetUtils, not here.</p>
   *
   * @param fieldName Field path (e.g., "user.profile.name", "items.list.element", "metadata.key_value.value")
   * @return Option containing a pair of canonical field name and the HoodieSchemaField, or Option.empty() if not found
   */
  public Option<Pair<String, HoodieSchemaField>> getNestedField(String fieldName) {
    ValidationUtils.checkArgument(fieldName != null && !fieldName.isEmpty(), "Field name cannot be null or empty");
    return getNestedFieldInternal(this, fieldName, 0, "");
  }

  /**
   * Internal helper method for recursively retrieving nested fields using offset-based navigation.
   *
   * @param schema   the current schema to search in
   * @param fullPath the full field path string
   * @param offset   current position in fullPath
   * @param prefix   the accumulated field path prefix
   * @return Option containing a pair of canonical field name and the HoodieSchemaField, or Option.empty() if field not found
   */
  private static Option<Pair<String, HoodieSchemaField>> getNestedFieldInternal(
      HoodieSchema schema, String fullPath, int offset, String prefix) {
    HoodieSchema nonNullableSchema = schema.getNonNullType();
    int nextDot = fullPath.indexOf('.', offset);
    // Terminal case: no more dots in this segment
    if (nextDot == -1) {
      String fieldName = fullPath.substring(offset);
      // Handle RECORD terminal case
      if (nonNullableSchema.getType() != HoodieSchemaType.RECORD) {
        return Option.empty();
      }
      return nonNullableSchema.getField(fieldName)
          .map(field -> Pair.of(prefix + fieldName, field));
    }
    // Recursive case: more nesting to explore
    String rootFieldName = fullPath.substring(offset, nextDot);
    int nextOffset = nextDot + 1;
    // Handle RECORD: standard field navigation
    if (nonNullableSchema.getType() == HoodieSchemaType.RECORD) {
      return nonNullableSchema.getField(rootFieldName)
          .flatMap(field -> getNestedFieldInternal(field.schema(), fullPath, nextOffset, prefix + rootFieldName + "."));
    }
    // Handle ARRAY: expect ".list.element"
    if (nonNullableSchema.getType() == HoodieSchemaType.ARRAY && ARRAY_LIST.equals(rootFieldName)) {
      return handleArrayNavigation(nonNullableSchema, fullPath, nextOffset, prefix);
    }
    // Handle MAP: expect ".key_value.key" or ".key_value.value"
    if (nonNullableSchema.getType() == HoodieSchemaType.MAP && MAP_KEY_VALUE.equals(rootFieldName)) {
      return handleMapNavigation(nonNullableSchema, fullPath, nextOffset, prefix);
    }
    return Option.empty();
  }

  /**
   * Handles navigation into ARRAY types using the ".list.element" pattern.
   *
   * @param arraySchema the ARRAY schema to navigate into
   * @param fullPath    the full field path string
   * @param offset      current position in fullPath (should point to "element")
   * @param prefix      the accumulated field path prefix
   * @return Option containing the nested field, or Option.empty() if invalid path
   */
  private static Option<Pair<String, HoodieSchemaField>> handleArrayNavigation(
      HoodieSchema arraySchema, String fullPath, int offset, String prefix) {
    int nextPos = getNextOffset(fullPath, offset, ARRAY_ELEMENT);
    if (nextPos == -1) {
      return Option.empty();
    }

    HoodieSchema elementSchema = arraySchema.getElementType();
    if (nextPos == fullPath.length()) {
      return Option.of(Pair.of(prefix + ARRAY_LIST_ELEMENT,
          HoodieSchemaField.of(ARRAY_ELEMENT, elementSchema, null, null)));
    }
    return getNestedFieldInternal(elementSchema, fullPath, nextPos, prefix + ARRAY_LIST_ELEMENT + ".");
  }

  /**
   * Handles navigation into MAP types using the Parquet-style ".key_value.key" or ".key_value.value" patterns.
   *
   * @param mapSchema the MAP schema to navigate into
   * @param fullPath  the full field path string
   * @param offset    current position in fullPath (should point to "key" or "value")
   * @param prefix    the accumulated field path prefix
   * @return Option containing the nested field, or Option.empty() if invalid path
   */
  private static Option<Pair<String, HoodieSchemaField>> handleMapNavigation(
      HoodieSchema mapSchema, String fullPath, int offset, String prefix) {
    // Check for "key" path
    int keyPos = getNextOffset(fullPath, offset, MAP_KEY);
    if (keyPos != -1) {
      if (keyPos == fullPath.length()) {
        return Option.of(Pair.of(prefix + MAP_KEY_VALUE_KEY,
            HoodieSchemaField.of(MAP_KEY, mapSchema.getKeyType(), null, null)));
      }
      // Map keys are primitives, cannot navigate further
      return Option.empty();
    }

    // Check for "value" path
    int valuePos = getNextOffset(fullPath, offset, MAP_VALUE);
    if (valuePos == -1) {
      return Option.empty();
    }

    HoodieSchema valueSchema = mapSchema.getValueType();
    if (valuePos == fullPath.length()) {
      return Option.of(Pair.of(prefix + MAP_KEY_VALUE_VALUE,
          HoodieSchemaField.of(MAP_VALUE, valueSchema, null, null)));
    }
    return getNestedFieldInternal(valueSchema, fullPath, valuePos, prefix + MAP_KEY_VALUE_VALUE + ".");
  }

  /**
   * Advances offset past a component name in the path, handling end-of-path and dot separator.
   *
   * @param path      the full path string
   * @param offset    current position in path
   * @param component the component name to match (e.g., "element", "key", "value")
   * @return new offset after component and dot, or path.length() if at end, or -1 if no match
   */
  private static int getNextOffset(String path, int offset, String component) {
    if (!path.regionMatches(offset, component, 0, component.length())) {
      return -1;
    }
    int next = offset + component.length();
    if (next == path.length()) {
      return next;
    }
    return (path.charAt(next) == '.') ? next + 1 : -1;
  }

  /**
   * Converts this HoodieSchema to an Avro Schema.
   * This is an alias for getAvroSchema() provided for API consistency.
   *
   * @return the equivalent Avro Schema
   */
  public Schema toAvroSchema() {
    return getAvroSchema();
  }

  /**
   * Returns the JSON representation of this schema.
   *
   * @return JSON schema string
   */
  public String toString() {
    return avroSchema.toString();
  }

  /**
   * Returns a pretty-printed JSON representation of this schema.
   *
   * @return pretty-printed JSON schema string
   */
  public String toString(boolean pretty) {
    return avroSchema.toString(pretty);
  }

  @Override
  public boolean equals(Object obj) {
    if (this == obj) {
      return true;
    }
    if (obj == null || getClass() != obj.getClass()) {
      return false;
    }
    HoodieSchema that = (HoodieSchema) obj;
    return Objects.equals(avroSchema, that.avroSchema);
  }

  // Static utility methods for table schema operations

  @Override
  public int hashCode() {
    return Objects.hash(avroSchema);
  }

  /**
   * Parser class for parsing JSON schemas, equivalent to Avro's Schema.Parser.
   *
   * <p>This provides a Hudi-specific way to parse JSON schema strings while
   * maintaining compatibility with Avro's parsing behavior.</p>
   *
   * <p>Usage example:
   * <pre>{@code
   * HoodieSchema schema = new HoodieSchema.Parser().parse(jsonSchemaString);
   * }</pre></p>
   */
  public static class Parser {

    private final Schema.Parser avroParser;

    /**
     * Creates a new HoodieSchema Parser.
     */
    public Parser() {
      this.avroParser = new Schema.Parser();
    }

    public Parser(boolean validateDefaults) {
      this.avroParser = new Schema.Parser().setValidateDefaults(validateDefaults);
    }

    /**
     * Parses a JSON schema string.
     *
     * @param jsonSchema the JSON schema string to parse
     * @return parsed HoodieSchema
     * @throws HoodieAvroSchemaException if the schema string is invalid
     */
    public HoodieSchema parse(String jsonSchema) {
      ValidationUtils.checkArgument(jsonSchema != null && !jsonSchema.trim().isEmpty(),
          "Schema string cannot be null or empty");

      try {
        Schema avroSchema = avroParser.parse(jsonSchema);
        return fromAvroSchema(avroSchema);
      } catch (IllegalArgumentException e) {
        throw new HoodieAvroSchemaException("Invalid schema string format", e);
      } catch (Exception e) {
        throw new HoodieAvroSchemaException("Failed to parse schema: " + jsonSchema, e);
      }
    }

    /**
     * Parses a schema from an InputStream.
     *
     * @param inputStream the InputStream containing the JSON schema
     * @return parsed HoodieSchema
     * @throws HoodieIOException if reading from the stream fails
     */
    public HoodieSchema parse(InputStream inputStream) {
      ValidationUtils.checkArgument(inputStream != null, "InputStream cannot be null");

      try {
        Schema avroSchema = avroParser.parse(inputStream);
        return fromAvroSchema(avroSchema);
      } catch (IOException e) {
        throw new HoodieIOException("Failed to parse schema from InputStream", e);
      } catch (IllegalArgumentException e) {
        throw new HoodieAvroSchemaException("Invalid schema format in InputStream", e);
      } catch (Exception e) {
        throw new HoodieAvroSchemaException("Failed to parse schema from InputStream", e);
      }
    }
  }

  /**
   * Builder class for constructing HoodieSchema instances with a fluent API.
   *
   * <p>This builder provides a convenient way to construct complex schemas
   * while maintaining binary compatibility with Avro by building the underlying
   * Avro schema and wrapping it.</p>
   *
   * <p>Usage example:
   * <pre>{@code
   * HoodieSchema recordSchema = new HoodieSchema.Builder(HoodieSchemaType.RECORD)
   *     .setName("User")
   *     .setNamespace("com.example")
   *     .setDoc("User record schema")
   *     .setFields(fields)
   *     .build();
   * }</pre></p>
   */
  public static class Builder {

    private final HoodieSchemaType type;
    private String name;
    private String namespace;
    private String doc;
    private List<HoodieSchemaField> fields;
    private List<HoodieSchema> unionTypes;
    private HoodieSchema elementType;
    private HoodieSchema valueType;
    private int fixedSize;
    private List<String> enumSymbols;

    /**
     * Creates a new builder for the specified schema type.
     *
     * @param type the schema type to build
     * @throws IllegalArgumentException if type is null
     */
    public Builder(HoodieSchemaType type) {
      ValidationUtils.checkArgument(type != null, "Schema type cannot be null");
      this.type = type;
    }

    /**
     * Sets the name for named schema types (RECORD, ENUM, FIXED).
     *
     * @param name the schema name
     * @return this builder for chaining
     */
    public Builder setName(String name) {
      this.name = name;
      return this;
    }

    /**
     * Sets the namespace for named schema types.
     *
     * @param namespace the schema namespace
     * @return this builder for chaining
     */
    public Builder setNamespace(String namespace) {
      this.namespace = namespace;
      return this;
    }

    /**
     * Sets the documentation string.
     *
     * @param doc the documentation string
     * @return this builder for chaining
     */
    public Builder setDoc(String doc) {
      this.doc = doc;
      return this;
    }

    /**
     * Sets the fields for RECORD schemas.
     *
     * @param fields the list of fields
     * @return this builder for chaining
     */
    public Builder setFields(List<HoodieSchemaField> fields) {
      this.fields = fields;
      return this;
    }

    /**
     * Sets the union types for UNION schemas.
     *
     * @param unionTypes the list of schemas in the union
     * @return this builder for chaining
     */
    public Builder setUnionTypes(List<HoodieSchema> unionTypes) {
      this.unionTypes = unionTypes;
      return this;
    }

    /**
     * Sets the element type for ARRAY schemas.
     *
     * @param elementType the schema of array elements
     * @return this builder for chaining
     */
    public Builder setElementType(HoodieSchema elementType) {
      this.elementType = elementType;
      return this;
    }

    /**
     * Sets the value type for MAP schemas.
     *
     * @param valueType the schema of map values
     * @return this builder for chaining
     */
    public Builder setValueType(HoodieSchema valueType) {
      this.valueType = valueType;
      return this;
    }

    /**
     * Sets the size for FIXED schemas.
     *
     * @param fixedSize the size in bytes
     * @return this builder for chaining
     */
    public Builder setFixedSize(int fixedSize) {
      this.fixedSize = fixedSize;
      return this;
    }

    /**
     * Sets the symbols for ENUM schemas.
     *
     * @param enumSymbols the list of enum symbols
     * @return this builder for chaining
     */
    public Builder setEnumSymbols(List<String> enumSymbols) {
      this.enumSymbols = enumSymbols;
      return this;
    }

    /**
     * Builds the HoodieSchema instance.
     *
     * @return new HoodieSchema instance
     * @throws IllegalArgumentException if required properties are missing or invalid
     */
    public HoodieSchema build() {
      Schema avroSchema;

      switch (type) {
        case NULL:
        case BOOLEAN:
        case INT:
        case LONG:
        case FLOAT:
        case DOUBLE:
        case BYTES:
        case STRING:
          avroSchema = Schema.create(type.toAvroType());
          break;

        case RECORD:
          ValidationUtils.checkArgument(name != null && !name.isEmpty(), "Record name is required");
          ValidationUtils.checkArgument(fields != null, "Record fields are required");

          List<Schema.Field> avroFields = fields.stream()
              .map(HoodieSchemaField::getAvroField)
              .collect(Collectors.toList());

          avroSchema = Schema.createRecord(name, doc, namespace, false);
          avroSchema.setFields(avroFields);
          break;

        case ARRAY:
          ValidationUtils.checkArgument(elementType != null, "Array element type is required");
          avroSchema = Schema.createArray(elementType.getAvroSchema());
          break;

        case MAP:
          ValidationUtils.checkArgument(valueType != null, "Map value type is required");
          avroSchema = Schema.createMap(valueType.getAvroSchema());
          break;

        case UNION:
          ValidationUtils.checkArgument(unionTypes != null && !unionTypes.isEmpty(), "Union types are required");
          List<Schema> avroUnionTypes = unionTypes.stream()
              .map(HoodieSchema::getAvroSchema)
              .collect(Collectors.toList());
          avroSchema = Schema.createUnion(avroUnionTypes);
          break;

        case ENUM:
          ValidationUtils.checkArgument(name != null && !name.isEmpty(), "Enum name is required");
          ValidationUtils.checkArgument(enumSymbols != null && !enumSymbols.isEmpty(),
              "Enum symbols are required");
          avroSchema = Schema.createEnum(name, doc, namespace, enumSymbols);
          break;

        case FIXED:
          ValidationUtils.checkArgument(name != null && !name.isEmpty(), "Fixed name is required");
          ValidationUtils.checkArgument(fixedSize > 0, "Fixed size must be positive: " + fixedSize);
          avroSchema = Schema.createFixed(name, doc, namespace, fixedSize);
          break;

        default:
          throw new IllegalArgumentException("Unsupported schema type: " + type);
      }

      return new HoodieSchema(avroSchema);
    }
  }

  public static class Decimal extends HoodieSchema {
    @Getter
    private final int precision;
    @Getter
    private final int scale;
    private final Option<Integer> fixedSize;

    /**
     * Creates a new HoodieSchema wrapping the given Avro schema.
     *
     * @param avroSchema the Avro schema to wrap, cannot be null
     * @throws IllegalArgumentException if avroSchema is null or does not have a valid decimal logical type
     */
    private Decimal(Schema avroSchema) {
      super(avroSchema);
      LogicalType logicalType = avroSchema.getLogicalType();
      if (!(logicalType instanceof LogicalTypes.Decimal)) {
        throw new IllegalArgumentException("Decimal schema does not have a decimal logical type: " + avroSchema);
      }
      this.precision = ((LogicalTypes.Decimal) logicalType).getPrecision();
      this.scale = ((LogicalTypes.Decimal) logicalType).getScale();
      if (avroSchema.getType() == Schema.Type.FIXED) {
        this.fixedSize = Option.of(avroSchema.getFixedSize());
      } else {
        this.fixedSize = Option.empty();
      }
    }

    @Override
    public String getName() {
      return String.format("decimal(%d,%d)", precision, scale);
    }

    public boolean isFixed() {
      return fixedSize.isPresent();
    }

    @Override
    public int getFixedSize() {
      if (fixedSize.isPresent()) {
        return fixedSize.get();
      } else {
        throw new IllegalStateException("Cannot get fixed size from non-fixed decimal schema");
      }
    }

    @Override
    public boolean equals(Object o) {
      if (o == null || getClass() != o.getClass()) {
        return false;
      }
      if (!super.equals(o)) {
        return false;
      }
      Decimal decimal = (Decimal) o;
      return precision == decimal.precision && scale == decimal.scale && Objects.equals(fixedSize, decimal.fixedSize);
    }

    @Override
    public int hashCode() {
      return Objects.hash(super.hashCode(), precision, scale, fixedSize);
    }
  }

  /**
   * Represents a fixed-dimension, typed-element vector stored as an Avro FIXED field.
   *
   * <p>Each element is serialized contiguously in little-endian byte order
   * ({@link VectorLogicalType#VECTOR_BYTE_ORDER}).
   *
   * <p>Supported element types and their per-element byte sizes:
   * <ul>
   *   <li>{@link VectorElementType#FLOAT}  — 4 bytes (IEEE 754 single-precision)</li>
   *   <li>{@link VectorElementType#DOUBLE} — 8 bytes (IEEE 754 double-precision)</li>
   *   <li>{@link VectorElementType#INT8}   — 1 byte  (signed 8-bit integer)</li>
   * </ul>
   *
   * <p>The total FIXED size is {@code dimension * elementType.getElementSize()} bytes.
   */
  public static class Vector extends HoodieSchema {
    private static final String DEFAULT_NAME = "vector";

    /**
     * Enum representing vector element data types.
     */
    public enum VectorElementType {
      FLOAT(4),
      DOUBLE(8),
      INT8(1);

      private final int elementSize;

      VectorElementType(int elementSize) {
        this.elementSize = elementSize;
      }

      /**
       * Returns the byte size of a single element.
       *
       * @return number of bytes per element
       */
      public int getElementSize() {
        return elementSize;
      }

      /**
       * Converts a string to VectorElementType enum.
       *
       * @param name the element type name (e.g., "FLOAT", "DOUBLE", "INT8")
       * @return the corresponding enum value
       * @throws IllegalArgumentException if name is unknown
       */
      public static VectorElementType fromString(String name) {
        for (VectorElementType type : values()) {
          if (type.name().equalsIgnoreCase(name)) {
            return type;
          }
        }
        throw new IllegalArgumentException("Unknown element type: " + name);
      }
    }

    /**
     * Enum representing the physical storage format backing a vector.
     */
    public enum StorageBacking {
      FIXED_BYTES;

      /**
       * Converts a string to StorageBacking enum.
       *
       * @param name the storage backing name (e.g., "FIXED_BYTES")
       * @return the corresponding enum value
       * @throws IllegalArgumentException if name is unknown
       */
      public static StorageBacking fromString(String name) {
        for (StorageBacking b : values()) {
          if (b.name().equalsIgnoreCase(name)) {
            return b;
          }
        }
        throw new IllegalArgumentException("Unknown storage backing: " + name);
      }
    }

    private final int dimension;
    private final VectorElementType elementType;
    private final StorageBacking storageBacking;

    /**
     * Creates Vector from pre-built schema (used by factory methods).
     *
     * @param avroSchema the Avro schema to wrap, must be a valid Vector schema
     * @throws IllegalArgumentException if avroSchema is null or not a valid Vector schema
     */
    Vector(Schema avroSchema) {
      super(avroSchema);

      // Extract properties from LogicalType
      LogicalType logicalType = avroSchema.getLogicalType();
      if (!(logicalType instanceof VectorLogicalType)) {
        throw new IllegalArgumentException(
          "Schema must have VectorLogicalType, got: " + logicalType);
      }

      VectorLogicalType vectorLogicalType = (VectorLogicalType) logicalType;
      this.dimension = vectorLogicalType.getDimension();
      this.elementType = VectorElementType.fromString(vectorLogicalType.getElementType());
      this.storageBacking = StorageBacking.fromString(vectorLogicalType.getStorageBacking());

      // Validate schema structure
      validateVectorSchema(avroSchema);
    }

    @Override
    public String getName() {
      return VectorLogicalType.VECTOR_LOGICAL_TYPE_NAME;
    }

    @Override
    public HoodieSchemaType getType() {
      return HoodieSchemaType.VECTOR;
    }

    /**
     * Returns the type descriptor string for this vector, e.g. "VECTOR(128)" or "VECTOR(512, DOUBLE)".
     * Default element type (FLOAT) is omitted.
     */
    public String toTypeDescriptor() {
      boolean defaultElemType = getVectorElementType() == VectorElementType.FLOAT;
      boolean defaultBacking = getStorageBacking() == StorageBacking.FIXED_BYTES;
      if (defaultElemType && defaultBacking) {
        return "VECTOR(" + getDimension() + ")";
      } else if (defaultBacking) {
        return "VECTOR(" + getDimension() + ", " + getVectorElementType() + ")";
      }
      return "VECTOR(" + getDimension() + ", " + getVectorElementType() + ", " + getStorageBacking() + ")";
    }

    /**
     * Creates vector schema with specified dimension and element type.
     *
     * @param name fixed type name (not null)
     * @param dimension vector dimension (must be > 0)
     * @param elementType element type (defaults to FLOAT if null)
     * @return new Vector schema
     */
    private static Schema createSchema(String name, int dimension, VectorElementType elementType) {
      return createSchema(name, dimension, elementType, StorageBacking.FIXED_BYTES);
    }

    private static Schema createSchema(String name, int dimension, VectorElementType elementType,
                                        StorageBacking storageBacking) {
      ValidationUtils.checkArgument(dimension > 0,
          () -> "Vector dimension must be positive: " + dimension);

      // Validate elementType
      VectorElementType resolvedElementType = elementType != null ? elementType : VectorElementType.FLOAT;
      StorageBacking resolvedBacking = storageBacking != null ? storageBacking : StorageBacking.FIXED_BYTES;

      // Calculate fixed size: dimension × element size in bytes
      int elementSize = resolvedElementType.getElementSize();
      int fixedSize = dimension * elementSize;

      // Create fixed Schema
      Schema vectorSchema = Schema.createFixed(name, null, null, fixedSize);

      // Apply logical type with properties directly to FIXED
      VectorLogicalType vectorLogicalType = new VectorLogicalType(dimension, resolvedElementType.name(), resolvedBacking.name());
      vectorLogicalType.addToSchema(vectorSchema);

      return vectorSchema;
    }

    /**
     * Validates that the given Avro schema conforms to Vector specification.
     *
     * @param avroSchema the schema to validate
     * @throws IllegalArgumentException if schema is invalid
     */
    private void validateVectorSchema(Schema avroSchema) {
      // Verify FIXED size matches: dimension × elementSize
      int expectedSize = dimension * elementType.getElementSize();
      int actualSize = avroSchema.getFixedSize();
      ValidationUtils.checkArgument(actualSize == expectedSize,
          () -> "Vector FIXED size mismatch: expected " + expectedSize
                + " bytes (dimension=" + dimension + " × elementSize="
                + elementType.getElementSize() + "), got " + actualSize);
    }

    /**
     * Returns the dimension of this vector.
     *
     * @return vector dimension (always > 0)
     */
    public int getDimension() {
      return dimension;
    }

    /**
     * Returns the element type of this vector.
     *
     * @return element type enum (e.g., {@link VectorElementType#FLOAT}, {@link VectorElementType#DOUBLE}, {@link VectorElementType#INT8})
     */
    public VectorElementType getVectorElementType() {
      return elementType;
    }

    /**
     * Returns the storage backing type.
     *
     * @return storage backing enum value
     */
    public StorageBacking getStorageBacking() {
      return storageBacking;
    }

    /**
     * Returns the size of the fixed bytes backing this vector.
     *
     * @return size in bytes (dimension × elementSize)
     */
    public int getFixedSize() {
      return getAvroSchema().getFixedSize();
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (o == null || getClass() != o.getClass()) {
        return false;
      }
      if (!super.equals(o)) {
        return false;
      }
      Vector vector = (Vector) o;
      return dimension == vector.dimension
          && Objects.equals(elementType, vector.elementType)
          && Objects.equals(storageBacking, vector.storageBacking);
    }

    @Override
    public int hashCode() {
      return Objects.hash(super.hashCode(), dimension, elementType, storageBacking);
    }
  }

  public static class Timestamp extends HoodieSchema {
    @Getter
    private final boolean isUtcAdjusted;
    @Getter
    private final TimePrecision precision;

    /**
     * Creates a new HoodieSchema wrapping the given Avro schema.
     *
     * @param avroSchema the Avro schema to wrap, cannot be null
     * @throws IllegalArgumentException if avroSchema is null or does not have a valid timestamp logical type
     */
    private Timestamp(Schema avroSchema) {
      super(avroSchema);
      LogicalType logicalType = avroSchema.getLogicalType();
      if (logicalType == null) {
        throw new IllegalArgumentException("Timestamp schema does not have a logical type: " + avroSchema);
      } else if (logicalType instanceof LogicalTypes.TimestampMillis) {
        this.precision = TimePrecision.MILLIS;
        this.isUtcAdjusted = true;
      } else if (logicalType instanceof LogicalTypes.TimestampMicros) {
        this.precision = TimePrecision.MICROS;
        this.isUtcAdjusted = true;
      } else if (logicalType instanceof LogicalTypes.LocalTimestampMillis) {
        this.precision = TimePrecision.MILLIS;
        this.isUtcAdjusted = false;
      } else if (logicalType instanceof LogicalTypes.LocalTimestampMicros) {
        this.precision = TimePrecision.MICROS;
        this.isUtcAdjusted = false;
      } else {
        throw new IllegalArgumentException("Unsupported timestamp logical type: " + logicalType);
      }
    }

    @Override
    public String getName() {
      if (isUtcAdjusted) {
        if (precision == TimePrecision.MILLIS) {
          return "timestamp-millis";
        } else {
          return "timestamp-micros";
        }
      } else {
        if (precision == TimePrecision.MILLIS) {
          return "local-timestamp-millis";
        } else {
          return "local-timestamp-micros";
        }
      }
    }

    @Override
    public boolean equals(Object o) {
      if (o == null || getClass() != o.getClass()) {
        return false;
      }
      if (!super.equals(o)) {
        return false;
      }
      Timestamp timestamp = (Timestamp) o;
      return isUtcAdjusted == timestamp.isUtcAdjusted && precision == timestamp.precision;
    }

    @Override
    public int hashCode() {
      return Objects.hash(super.hashCode(), isUtcAdjusted, precision);
    }
  }

  public static class Time extends HoodieSchema {
    @Getter
    private final TimePrecision precision;

    /**
     * Creates a new HoodieSchema wrapping the given Avro schema.
     *
     * @param avroSchema the Avro schema to wrap, cannot be null
     * @throws IllegalArgumentException if avroSchema is null or does not have a valid time logical type
     */
    private Time(Schema avroSchema) {
      super(avroSchema);
      LogicalType logicalType = avroSchema.getLogicalType();
      if (logicalType == null) {
        throw new IllegalArgumentException("Time schema does not have a logical type: " + avroSchema);
      } else if (logicalType instanceof LogicalTypes.TimeMillis) {
        this.precision = TimePrecision.MILLIS;
      } else if (logicalType instanceof LogicalTypes.TimeMicros) {
        this.precision = TimePrecision.MICROS;
      } else {
        throw new IllegalArgumentException("Unsupported time logical type: " + logicalType);
      }
    }

    @Override
    public String getName() {
      if (precision == TimePrecision.MILLIS) {
        return "time-millis";
      } else {
        return "time-micros";
      }
    }

    @Override
    public boolean equals(Object o) {
      if (o == null || getClass() != o.getClass()) {
        return false;
      }
      if (!super.equals(o)) {
        return false;
      }
      Time time = (Time) o;
      return precision == time.precision;
    }

    @Override
    public int hashCode() {
      return Objects.hash(super.hashCode(), precision);
    }
  }

  public enum TimePrecision {
    MILLIS,
    MICROS
  }

  /**
   * Custom Avro LogicalType for Variant.
   * This logical type is applied to RECORD schemas that represent Variant types.
   *
   * <p>This is a singleton type - use {@link #variant()} to get the instance.</p>
   */
  static class VariantLogicalType extends LogicalType {

    private static final String VARIANT_LOGICAL_TYPE_NAME = "variant";
    // Eager initialization of singleton
    private static final VariantLogicalType INSTANCE = new VariantLogicalType();

    private VariantLogicalType() {
      super(VariantLogicalType.VARIANT_LOGICAL_TYPE_NAME);
    }

    /**
     * Returns the singleton instance of VariantLogicalType.
     *
     * @return the Variant logical type instance
     */
    public static VariantLogicalType variant() {
      return INSTANCE;
    }

    @Override
    public void validate(Schema schema) {
      super.validate(schema);
      if (schema.getType() != Schema.Type.RECORD) {
        throw new IllegalArgumentException("Variant logical type can only be applied to RECORD schemas, got: " + schema.getType());
      }
    }
  }

  public static class VectorLogicalType extends LogicalType {
    private static final String VECTOR_LOGICAL_TYPE_NAME = "vector";
    private static final String PROP_DIMENSION = "dimension";
    private static final String PROP_ELEMENT_TYPE = "elementType";
    private static final String PROP_STORAGE_BACKING = "storageBacking";

    /**
     * Byte order used for serializing/deserializing vector elements (FLOAT, DOUBLE, etc).
     * Little-endian is chosen for compatibility with file formats.
     */
    public static final ByteOrder VECTOR_BYTE_ORDER = ByteOrder.LITTLE_ENDIAN;

    private final int dimension;
    private final String elementType;
    private final String storageBacking;

    public VectorLogicalType(int dimension, String elementType, String storageBacking) {
      super(VectorLogicalType.VECTOR_LOGICAL_TYPE_NAME);
      ValidationUtils.checkArgument(dimension > 0,
          () -> "Vector dimension must be positive: " + dimension);
      ValidationUtils.checkArgument(elementType != null && !elementType.isEmpty(),
          () -> "Element type cannot be null or empty");
      ValidationUtils.checkArgument(storageBacking != null && !storageBacking.isEmpty(),
          () -> "Storage backing cannot be null or empty");

      this.dimension = dimension;
      this.elementType = elementType;
      this.storageBacking = storageBacking;
    }

    public int getDimension() {
      return dimension;
    }

    public String getElementType() {
      return elementType;
    }

    public String getStorageBacking() {
      return storageBacking;
    }

    @Override
    public Schema addToSchema(Schema schema) {
      super.addToSchema(schema);
      schema.addProp(PROP_DIMENSION, dimension);
      schema.addProp(PROP_ELEMENT_TYPE, elementType);
      schema.addProp(PROP_STORAGE_BACKING, storageBacking);
      return schema;
    }
  }

  /**
   * Factory for creating VectorLogicalType instances.
   */
  private static class VectorLogicalTypeFactory implements LogicalTypes.LogicalTypeFactory {
    @Override
    public LogicalType fromSchema(Schema schema) {
      // Extract properties from schema, defensively handling string-serialized values
      Object dimObj = schema.getObjectProp(VectorLogicalType.PROP_DIMENSION);
      int dimension = 0;
      if (dimObj != null) {
        try {
          dimension = Integer.parseInt(String.valueOf(dimObj));
        } catch (NumberFormatException e) {
          throw new IllegalArgumentException("Invalid vector dimension property: " + dimObj);
        }
      }
      ValidationUtils.checkArgument(dimension > 0,
          () -> "Missing or invalid 'dimension' property in vector schema");

      String elementType = schema.getProp(VectorLogicalType.PROP_ELEMENT_TYPE);
      if (elementType == null) {
        elementType = Vector.VectorElementType.FLOAT.name();
      }

      String storageBacking = schema.getProp(VectorLogicalType.PROP_STORAGE_BACKING);
      if (storageBacking == null) {
        storageBacking = Vector.StorageBacking.FIXED_BYTES.name(); // default
      }

      return new VectorLogicalType(dimension, elementType, storageBacking);
    }

    @Override
    public String getTypeName() {
      return VectorLogicalType.VECTOR_LOGICAL_TYPE_NAME;
    }
  }

  /**
   * Factory for creating VariantLogicalType instances.
   */
  private static class VariantLogicalTypeFactory implements LogicalTypes.LogicalTypeFactory {
    @Override
    public LogicalType fromSchema(Schema schema) {
      return VariantLogicalType.variant();
    }

    @Override
    public String getTypeName() {
      return VariantLogicalType.VARIANT_LOGICAL_TYPE_NAME;
    }
  }

  /**
   * Variant schema type representing semi-structured data that can store values of different types.
   *
   * <p>According to the Parquet specification, a Variant is represented as a record/group with binary fields:
   * <ul>
   *   <li>metadata: Binary field containing the Variant metadata component (always required)</li>
   *   <li>value: Binary field containing the Variant value component (required for unshredded, optional for shredded)</li>
   *   <li>typed_value: Optional field for shredded variants, stores values matching a specific type (type varies)</li>
   * </ul>
   * </p>
   *
   * <p>This implementation supports both:</p>
   * <ul>
   *   <li><b>Unshredded Variant</b>: metadata (required) and value (required) fields.</li>
   *   <li><b>Shredded Variant</b>: metadata (required), value (optional), and typed_value (optional).</li>
   * </ul>
   *
   * <p>Backwards compatibility:</p>
   * <ul>
   *   <li>Old Hudi versions will read it as a regular record with byte array fields</li>
   *   <li>New Hudi versions can detect it as a Variant type via the Avro LogicalType mechanism</li>
   * </ul>
   */
  public static class Variant extends HoodieSchema {

    private static final String VARIANT_DEFAULT_NAME = "variant";
    /** Root namespace of the record types {@link #plainTypedValueOf} generates; Hudi-owned. */
    private static final String PLAIN_TYPED_VALUE_NAMESPACE = "hoodie.variant.plain";
    public static final String VARIANT_METADATA_FIELD = "metadata";
    public static final String VARIANT_VALUE_FIELD = "value";
    public static final String VARIANT_TYPED_VALUE_FIELD = "typed_value";

    /**
     * -- GETTER --
     *  Checks if this is a shredded variant (has typed_value field or nullable value field).
     *
     * @return true if this is a shredded variant, false for unshredded
     */
    @Getter
    private final boolean isShredded;
    private final Option<HoodieSchema> typedValueSchema;

    /**
     * Creates a new Variant HoodieSchema wrapping the given Avro schema.
     *
     * @param avroSchema the Avro schema to wrap, must be a valid Variant schema
     * @throws IllegalArgumentException if avroSchema is null or not a valid Variant schema
     */
    private Variant(Schema avroSchema) {
      super(avroSchema);
      this.isShredded = determineIfShredded(avroSchema);
      this.typedValueSchema = extractTypedValueSchema(avroSchema);
      validateVariantSchema(avroSchema);
    }

    /**
     * Determines if the variant schema is shredded based on the value field nullability or presence of typed_value.
     *
     * @param avroSchema the schema to check
     * @return true if the value field is nullable or typed_value exists (shredded), false otherwise (unshredded)
     */
    private boolean determineIfShredded(Schema avroSchema) {
      // Check if typed_value field exists
      Schema.Field typedValueField = avroSchema.getField(VARIANT_TYPED_VALUE_FIELD);
      if (typedValueField != null) {
        return true;
      }

      // Check if value field is nullable
      Schema.Field valueField = avroSchema.getField(VARIANT_VALUE_FIELD);
      if (valueField == null) {
        return false;
      }
      Schema valueSchema = valueField.schema();
      if (valueSchema.getType() == Schema.Type.UNION) {
        return valueSchema.getTypes().stream().anyMatch(s -> s.getType() == Schema.Type.NULL);
      }
      return false;
    }

    /**
     * Extracts the typed_value field schema if present.
     *
     * @param avroSchema the schema to extract from
     * @return Option containing the typed_value schema, or Option.empty() if not present
     */
    private Option<HoodieSchema> extractTypedValueSchema(Schema avroSchema) {
      Schema.Field typedValueField = avroSchema.getField(VARIANT_TYPED_VALUE_FIELD);
      if (typedValueField != null) {
        HoodieSchema typedValue = HoodieSchema.fromAvroSchema(typedValueField.schema());
        // typed_value is declared nullable per the shredding spec; consumers want the value type.
        return Option.of(typedValue.isNullable() ? typedValue.getNonNullType() : typedValue);
      }
      return Option.empty();
    }

    /**
     * Validates that the given Avro schema conforms to the Variant specification.
     *
     * @param avroSchema the schema to validate
     * @throws IllegalArgumentException if the schema is not a valid Variant schema
     */
    private void validateVariantSchema(Schema avroSchema) {
      if (avroSchema.getType() != Schema.Type.RECORD) {
        throw new IllegalArgumentException("Variant schema must be a RECORD type, got: " + avroSchema.getType());
      }

      // Check for metadata field (always required)
      Schema.Field metadataField = avroSchema.getField(VARIANT_METADATA_FIELD);
      if (metadataField == null) {
        throw new IllegalArgumentException("Variant schema must have a '" + VARIANT_METADATA_FIELD + "' field");
      }
      if (metadataField.schema().getType() != Schema.Type.BYTES) {
        throw new IllegalArgumentException("Variant metadata field must be BYTES type, got: " + metadataField.schema().getType());
      }

      // Check for value field
      Schema.Field valueField = avroSchema.getField(VARIANT_VALUE_FIELD);
      if (valueField == null) {
        throw new IllegalArgumentException("Variant schema must have a '" + VARIANT_VALUE_FIELD + "' field");
      }

      Schema valueSchema = valueField.schema();
      if (isShredded) {
        // Shredded: value should be nullable (union with null and bytes)
        if (valueSchema.getType() == Schema.Type.UNION) {
          boolean hasNull = valueSchema.getTypes().stream().anyMatch(s -> s.getType() == Schema.Type.NULL);
          boolean hasBytes = valueSchema.getTypes().stream().anyMatch(s -> s.getType() == Schema.Type.BYTES);
          if (!hasNull || !hasBytes) {
            throw new IllegalArgumentException("Shredded Variant value field should be a union of [null, bytes]");
          }
        } else if (valueSchema.getType() != Schema.Type.BYTES) {
          // If not a union, it should at least be bytes (some shredded variants may have non-null value)
          throw new IllegalArgumentException("Shredded Variant value field must be BYTES or nullable BYTES, got: " + valueSchema.getType());
        }
        Option.ofNullable(avroSchema.getField(Variant.VARIANT_TYPED_VALUE_FIELD)).ifPresent(field -> {
          if (HoodieSchema.fromAvroSchema(field.schema()).containsBlobType()) {
            throw new IllegalArgumentException("Variant typed_value field cannot be or contain a BLOB type");
          }
        });
      } else {
        // Unshredded: value must be non-nullable bytes
        if (valueSchema.getType() != Schema.Type.BYTES) {
          throw new IllegalArgumentException("Unshredded Variant value field must be BYTES type, got: " + valueSchema.getType());
        }
      }
    }

    /**
     * Returns the metadata field schema.
     *
     * @return HoodieSchema for the metadata field (always BYTES)
     */
    public HoodieSchema getMetadataField() {
      Schema.Field metadataField = getAvroSchema().getField(VARIANT_METADATA_FIELD);
      return HoodieSchema.fromAvroSchema(metadataField.schema());
    }

    /**
     * Returns the value field schema.
     *
     * @return HoodieSchema for the value field (BYTES for unshredded, nullable BYTES for shredded)
     */
    public HoodieSchema getValueField() {
      Schema.Field valueField = getAvroSchema().getField(VARIANT_VALUE_FIELD);
      return HoodieSchema.fromAvroSchema(valueField.schema());
    }

    /**
     * Returns the typed_value field schema if present (shredded variants only).
     *
     * @return Option containing the typed_value schema, or Option.empty() if not present
     */
    public Option<HoodieSchema> getTypedValueField() {
      return typedValueSchema;
    }

    /**
     * Returns the typed_value schema with plain (unwrapped) types suitable for Spark shredding utilities, i.e. essentially removing the `value` field
     *
     * <p>If the typed_value follows the variant shredding spec (each object field is a struct
     * with {@code {value: bytes, typed_value: <type>}}), this extracts only the inner
     * typed_value types, recursively unwrapping nested objects and arrays. A value-only wrapper
     * ({@code {value}} with no typed_value, the spec form of a field that stays untyped) maps to
     * an unshredded VARIANT member.</p>
     *
     * <p>If the typed_value is already in plain form (created with {@code createVariantShredded}),
     * returns the schema as-is.</p>
     *
     * @return Option containing the plain typed_value schema, or Option.empty() if not present
     */
    public Option<HoodieSchema> getPlainTypedValueSchema() {
      if (!typedValueSchema.isPresent()) {
        return Option.empty();
      }
      return Option.of(plainTypedValueOf(typedValueSchema.get(), PLAIN_TYPED_VALUE_NAMESPACE, VARIANT_TYPED_VALUE_FIELD));
    }

    /**
     * Recursively converts a typed_value schema from the nested shredding-spec form to the
     * plain form; schemas not in the spec form pass through unchanged (already plain).
     *
     * <p>Generated record names encode the field path: every nesting level of a spec-form
     * schema is named {@code typed_value}, so reusing the source names (with a null namespace)
     * would make a nested plain record an Avro self-reference of its ancestor, which Spark's
     * schema converter rejects as recursion. The path goes into the NAMESPACE, one segment per
     * level ({@code hoodie.variant.plain.typed_value.a.b_plain} for {@code typed_value.a.b}),
     * so that paths which would concatenate to the same string ({@code a} under {@code b_c}
     * versus {@code a_b} under {@code c}) still get distinct full names: '.' separates
     * namespace segments and cannot occur inside an Avro name.</p>
     *
     * @param schema    the schema at this level
     * @param namespace the namespace of the records generated at this level
     * @param name      the name of this level (the field name, or {@code typed_value} at the root)
     */
    private static HoodieSchema plainTypedValueOf(HoodieSchema schema, String namespace, String name) {
      HoodieSchema unwrapped = schema.isNullable() ? schema.getNonNullType() : schema;

      if (unwrapped.getType() == HoodieSchemaType.RECORD) {
        List<HoodieSchemaField> fields = unwrapped.getFields();
        boolean isNestedForm = !fields.isEmpty() && fields.stream().allMatch(field -> {
          HoodieSchema fieldSchema = field.schema();
          if (fieldSchema.isNullable()) {
            fieldSchema = fieldSchema.getNonNullType();
          }
          return isShreddedFieldWrapper(fieldSchema);
        });
        if (!isNestedForm) {
          return schema;
        }

        List<HoodieSchemaField> plainFields = new ArrayList<>();
        for (HoodieSchemaField field : fields) {
          HoodieSchema fieldSchema = field.schema();
          if (fieldSchema.isNullable()) {
            fieldSchema = fieldSchema.getNonNullType();
          }
          plainFields.add(HoodieSchemaField.of(field.name(),
              unwrapFieldWrapper(fieldSchema, namespace + "." + name, field.name())));
        }
        return HoodieSchema.createRecord(name + "_plain", namespace, null, plainFields);
      }

      if (unwrapped.getType() == HoodieSchemaType.ARRAY) {
        HoodieSchema element = unwrapped.getElementType();
        HoodieSchema elementUnwrapped = element.isNullable() ? element.getNonNullType() : element;
        if (isShreddedFieldWrapper(elementUnwrapped)) {
          return HoodieSchema.createArray(unwrapFieldWrapper(elementUnwrapped, namespace + "." + name, "element"));
        }
        return schema;
      }

      // Scalars and other types are already plain.
      return schema;
    }

    /**
     * Whether {@code schema} is a spec-form shredded-field wrapper: a record of exactly
     * {@code {value: bytes}} or {@code {value: nullable bytes, typed_value: nullable type}}.
     */
    private static boolean isShreddedFieldWrapper(HoodieSchema schema) {
      if (schema.getType() != HoodieSchemaType.RECORD) {
        return false;
      }
      Option<HoodieSchemaField> valueSubField = schema.getField(VARIANT_VALUE_FIELD);
      if (!valueSubField.isPresent()) {
        return false;
      }
      HoodieSchema valueSchema = valueSubField.get().schema();
      HoodieSchema valueType = valueSchema.isNullable() ? valueSchema.getNonNullType() : valueSchema;
      if (valueType.getType() != HoodieSchemaType.BYTES) {
        return false;
      }
      if (schema.getFields().size() == 1) {
        // Value-only wrapper: the spec emits a required value for array elements and a
        // nullable value for object fields.
        return true;
      }
      Option<HoodieSchemaField> typedValueSubField = schema.getField(VARIANT_TYPED_VALUE_FIELD);
      return schema.getFields().size() == 2
          && valueSchema.isNullable()
          && typedValueSubField.isPresent()
          && typedValueSubField.get().schema().isNullable();
    }

    /**
     * Extracts the plain type of a spec-form shredded-field wrapper: its inner typed_value,
     * recursively unwrapped; or an unshredded VARIANT when the wrapper is value-only.
     */
    private static HoodieSchema unwrapFieldWrapper(HoodieSchema wrapper, String namespace, String name) {
      Option<HoodieSchemaField> innerTypedValue = wrapper.getField(VARIANT_TYPED_VALUE_FIELD);
      if (!innerTypedValue.isPresent()) {
        // Value-only wrapper: the member stays untyped. Unique name per member to avoid
        // same-name record clashes within one schema tree.
        return HoodieSchema.createVariant(name + "_variant", namespace, null);
      }
      return plainTypedValueOf(innerTypedValue.get().schema(), namespace, name);
    }

    @Override
    public String getName() {
      return VARIANT_DEFAULT_NAME;
    }

    /**
     * Returns the type of this schema.
     * Note: This override is not strictly necessary as the base class constructor
     * already sets the type correctly via HoodieSchemaType.fromAvro() which detects
     * the VariantLogicalType. This explicit override is provided for consistency
     * with other logical type subclasses (e.g., Blob) and for clarity.
     *
     * @return HoodieSchemaType.VARIANT
     */
    @Override
    public HoodieSchemaType getType() {
      return HoodieSchemaType.VARIANT;
    }

    @Override
    public boolean equals(Object o) {
      if (o == null || getClass() != o.getClass()) {
        return false;
      }
      if (!super.equals(o)) {
        return false;
      }
      Variant variant = (Variant) o;
      return isShredded == variant.isShredded && Objects.equals(typedValueSchema, variant.typedValueSchema);
    }

    @Override
    public int hashCode() {
      return Objects.hash(super.hashCode(), isShredded, typedValueSchema);
    }
  }

  static class BlobLogicalType extends LogicalType {

    private static final String BLOB_LOGICAL_TYPE_NAME = "blob";
    // Eager initialization of singleton
    private static final BlobLogicalType INSTANCE = new BlobLogicalType();

    private BlobLogicalType() {
      super(BlobLogicalType.BLOB_LOGICAL_TYPE_NAME);
    }

    public static BlobLogicalType blob() {
      return INSTANCE;
    }

    @Override
    public void validate(Schema schema) {
      super.validate(schema);
      if (schema.getType() != Schema.Type.RECORD) {
        throw new IllegalArgumentException("Blob logical type can only be applied to RECORD schemas, got: " + schema.getType());
      }
      if (!schema.getFields().equals(HoodieSchema.Blob.BLOB_FIELDS)) {
        throw new IllegalArgumentException("Blob logical type cannot be applied to schema: " + schema);
      }
    }
  }

  /**
   * Factory for creating BlobLogicalType instances.
   */
  private static class BlobLogicalTypeFactory implements LogicalTypes.LogicalTypeFactory {
    @Override
    public LogicalType fromSchema(Schema schema) {
      return BlobLogicalType.blob();
    }

    @Override
    public String getTypeName() {
      return BlobLogicalType.BLOB_LOGICAL_TYPE_NAME;
    }
  }

  /**
   * Blob types represent raw binary data. The data can be stored in-line as a byte array or out-of-line as a reference to a file or offset and length within that file.
   *
   * <p>An {@code external_path} with a URI scheme or a leading slash is read as given; any other path is relative to the
   * table base path.
   */
  public static class Blob extends HoodieSchema {
    public static final String TYPE_DESCRIPTOR = "BLOB";
    private static final String DEFAULT_NAME = "blob";
    // declared before BLOB_FIELDS: createBlobFields() reads it while the class is being initialized
    private static final Schema REFERENCE_SCHEMA = createReferenceSchema();
    private static final List<Schema.Field> BLOB_FIELDS = createBlobFields();
    private static final int REFERENCE_FIELD_COUNT = REFERENCE_SCHEMA.getFields().size();

    public static final String INLINE = "INLINE";
    public static final String OUT_OF_LINE = "OUT_OF_LINE";
    public static final String TYPE = "type";
    public static final String INLINE_DATA_FIELD = "data";
    public static final String EXTERNAL_REFERENCE = "reference";
    public static final String EXTERNAL_REFERENCE_PATH = "external_path";
    // if offset is not specified, it is assumed to be 0 (start of file)
    public static final String EXTERNAL_REFERENCE_OFFSET = "offset";
    // if length is not specified, it is assumed to be the rest of the file starting from offset
    public static final String EXTERNAL_REFERENCE_LENGTH = "length";
    public static final String EXTERNAL_REFERENCE_IS_MANAGED = "managed";

    public static int getFieldCount() {
      return BLOB_FIELDS.size();
    }

    public static int getReferenceFieldCount() {
      return REFERENCE_FIELD_COUNT;
    }

    /**
     * Creates a new HoodieSchema wrapping the given Avro schema.
     *
     * @param name Name for the blob schema
     * @throws IllegalArgumentException if avroSchema is null or does not have a valid blob logical type
     */
    private Blob(String name) {
      super(createSchema(name));
    }

    private Blob(Schema avroSchema) {
      super(avroSchema);
    }

    @Override
    public String getName() {
      return "blob";
    }

    @Override
    public HoodieSchemaType getType() {
      return HoodieSchemaType.BLOB;
    }

    /**
     * Returns the type descriptor string for Blob: "BLOB".
     */
    public String toTypeDescriptor() {
      return TYPE_DESCRIPTOR;
    }

    private static Schema createSchema(String name) {
      Schema blobSchema = Schema.createRecord(name, null, null, false);
      // each instance requires its own copy of the fields list
      List<Schema.Field> fields = new ArrayList<>(BLOB_FIELDS.size());
      for (Schema.Field field : BLOB_FIELDS) {
        fields.add(createNewSchemaField(field));
      }
      blobSchema.setFields(fields);
      BlobLogicalType.blob().addToSchema(blobSchema);
      return blobSchema;
    }

    private static Schema createReferenceSchema() {
      Schema referenceField = Schema.createRecord(EXTERNAL_REFERENCE, null, null, false);
      List<Schema.Field> referenceFields = Arrays.asList(
          new Schema.Field(EXTERNAL_REFERENCE_PATH, Schema.create(Schema.Type.STRING), null, null),
          new Schema.Field(EXTERNAL_REFERENCE_OFFSET, nullable(Schema.create(Schema.Type.LONG)), null, null),
          new Schema.Field(EXTERNAL_REFERENCE_LENGTH, nullable(Schema.create(Schema.Type.LONG)), null, null),
          new Schema.Field(EXTERNAL_REFERENCE_IS_MANAGED, Schema.create(Schema.Type.BOOLEAN), null, null)
      );
      referenceField.setFields(referenceFields);
      return referenceField;
    }

    private static List<Schema.Field> createBlobFields() {
      Schema bytesField = Schema.create(Schema.Type.BYTES);
      return Arrays.asList(
          new Schema.Field(TYPE, Schema.createEnum("blob_storage_type", null, null, Arrays.asList(INLINE, OUT_OF_LINE)), null, null),
          new Schema.Field(INLINE_DATA_FIELD, nullable(bytesField), null, Schema.Field.NULL_DEFAULT_VALUE),
          new Schema.Field(EXTERNAL_REFERENCE, nullable(REFERENCE_SCHEMA), null, Schema.Field.NULL_DEFAULT_VALUE)
      );
    }

    /**
     * Wraps the given schema into the canonical Avro nullable union {@code [null, schema]}. None of the blob
     * field types is NULL, so no further validation is needed here.
     */
    private static Schema nullable(Schema schema) {
      return Schema.createUnion(Schema.create(Schema.Type.NULL), schema);
    }
  }

  private void writeObject(ObjectOutputStream oos) throws IOException {
    oos.defaultWriteObject();
    oos.writeObject(avroSchema.toString());
  }

  private void readObject(ObjectInputStream ois)
      throws ClassNotFoundException, IOException {
    ois.defaultReadObject();
    String schemaString = (String) ois.readObject();
    avroSchema = new Schema.Parser().parse(schemaString);
    type = HoodieSchemaType.fromAvro(avroSchema);
  }
}

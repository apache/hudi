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

package org.apache.hudi.utilities.functional;

import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.exception.HoodieValidationException;
import org.apache.hudi.testutils.SparkClientFunctionalTestHarness;
import org.apache.hudi.utilities.exception.HoodieTransformException;
import org.apache.hudi.utilities.transform.ErrorTableAwareChainedTransformer;
import org.apache.hudi.utilities.transform.InstantAwareTransformer;
import org.apache.hudi.utilities.transform.Transformer;

import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static junit.framework.Assert.assertEquals;
import static junit.framework.Assert.assertNotNull;
import static org.apache.hudi.config.HoodieErrorTableConfig.ERROR_TABLE_ENABLED;
import static org.apache.hudi.utilities.streamer.BaseErrorTableWriter.ERROR_TABLE_CURRUPT_RECORD_COL_NAME;
import static org.apache.spark.sql.types.DataTypes.IntegerType;
import static org.apache.spark.sql.types.DataTypes.StringType;
import static org.apache.spark.sql.types.DataTypes.createStructField;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("functional")
public class TestErrorTableAwareChainedTransformer extends SparkClientFunctionalTestHarness {

  @Test
  public void testForErrorTableConfig() {
    Dataset<Row> original = getTestDataset();

    Transformer t1 = getErrorEventHandlerTransformer();
    Transformer t2 = (jsc, sparkSession, dataset, properties) -> dataset.withColumn("foo", dataset.col("foo").cast(IntegerType));
    ErrorTableAwareChainedTransformer transformer = new ErrorTableAwareChainedTransformer(Arrays.asList(t1, t2));
    TypedProperties properties = new TypedProperties();
    properties.setProperty(ERROR_TABLE_ENABLED.key(), "true");
    Dataset<Row> transformed = transformer.apply(jsc(), spark(), original, properties);
    List<Row> rows = transformed.collectAsList();
    assertArrayEquals(new String[]{"foo", ERROR_TABLE_CURRUPT_RECORD_COL_NAME}, transformed.columns());
    assertEquals(2, transformed.filter(new Column(ERROR_TABLE_CURRUPT_RECORD_COL_NAME)
        .isNotNull()).count());
    assertEquals(100, rows.get(0).getInt(0));
    assertEquals(200, rows.get(1).getInt(0));

  }

  @Test
  public void testForErrorRecordColumn() {
    Dataset<Row> original = getTestDataset();

    Transformer t1 = getErrorEventHandlerTransformer();
    Transformer t2 = getErrorRecordColumnDropTransformer();
    Transformer t3 = (jsc, sparkSession, dataset, properties) -> dataset.withColumn("foo",
        dataset.col("foo").cast(IntegerType));
    TypedProperties properties = new TypedProperties();
    properties.setProperty(ERROR_TABLE_ENABLED.key(), "true");
    ErrorTableAwareChainedTransformer transformer = new ErrorTableAwareChainedTransformer(Arrays.asList(t1, t2, t3));
    assertThrows(HoodieValidationException.class, () -> transformer.apply(jsc(), spark(), original, properties));
  }

  @Test
  void testInstantAwareMemberGetsTheInstantRightAfterItsInflightTransition() {
    List<String> events = new ArrayList<>();
    Transformer plain = (jsc, sparkSession, dataset, props) -> {
      events.add("plain");
      return dataset;
    };
    InstantAwareTransformer instantAware = new InstantAwareTransformer() {
      @Override
      public Dataset<Row> apply(JavaSparkContext jsc, SparkSession sparkSession,
                                Dataset<Row> dataset, TypedProperties props) {
        events.add("instant-aware without an instant");
        return dataset;
      }

      @Override
      public Dataset<Row> apply(JavaSparkContext jsc, SparkSession sparkSession,
                                Dataset<Row> dataset, TypedProperties props, String instantTime) {
        events.add("instant-aware@" + instantTime);
        return dataset;
      }
    };
    ErrorTableAwareChainedTransformer transformer = new ErrorTableAwareChainedTransformer(Arrays.asList(plain, instantAware));
    TypedProperties properties = new TypedProperties();
    properties.setProperty(ERROR_TABLE_ENABLED.key(), "true");

    assertTrue(transformer.isInstantAware(), "a chain with an instant-aware member needs the round's instant");
    Dataset<Row> transformed = transformer.apply(jsc(), spark(), getTestDataset(), properties, "001", () -> events.add("toInflight"));
    assertEquals(Arrays.asList("plain", "toInflight", "instant-aware@001"), events);
    assertCorruptRecordColumnAllNull(transformed);
  }

  @Test
  void testColumnProjectionReAddsNullCorruptRecordColumn() {
    // A custom transformer projecting columns drops _corrupt_record while it is still all null.
    Dataset<Row> transformed = applyWithErrorTableEnabled(getTestDataset(), getErrorRecordColumnDropTransformer());
    assertCorruptRecordColumnAllNull(transformed);
  }

  @Test
  void testColumnProjectionAfterTransformerKeepingNullCorruptRecordColumn() {
    // t1 keeps _corrupt_record without marking rows, so t2 may drop it.
    Transformer t1 = (jsc, sparkSession, dataset, props) -> dataset.withColumn("foo", dataset.col("foo").cast(IntegerType));
    Transformer t2 = getErrorRecordColumnDropTransformer();
    Dataset<Row> transformed = applyWithErrorTableEnabled(getTestDataset(), t1, t2);
    assertCorruptRecordColumnAllNull(transformed);
  }

  @Test
  void testErrorRecordsMarkedAfterColumnProjection() {
    // t1 drops _corrupt_record, t2 marks error records in the re-added column.
    Transformer t1 = getErrorRecordColumnDropTransformer();
    Transformer t2 = getErrorEventHandlerTransformer();
    Dataset<Row> transformed = applyWithErrorTableEnabled(getTestDataset(), t1, t2);

    assertArrayEquals(new String[]{"foo", ERROR_TABLE_CURRUPT_RECORD_COL_NAME}, transformed.columns());
    assertEquals(2, transformed.filter(new Column(ERROR_TABLE_CURRUPT_RECORD_COL_NAME).equalTo("true")).count());
  }

  @Test
  void testColumnProjectionWithSourceSuppliedCorruptRecordColumn() {
    // The source supplies _corrupt_record: dropping it is allowed only while it holds no values.
    Transformer columnFilter = getErrorRecordColumnDropTransformer();

    Dataset<Row> withoutErrors = getTestDataset().withColumn(ERROR_TABLE_CURRUPT_RECORD_COL_NAME, functions.lit(null).cast(StringType));
    assertCorruptRecordColumnAllNull(applyWithErrorTableEnabled(withoutErrors, columnFilter));

    Dataset<Row> withErrors = getTestDataset().withColumn(ERROR_TABLE_CURRUPT_RECORD_COL_NAME,
        functions.when(new Column("foo").equalTo("100"), functions.lit("{bad json")).otherwise(functions.lit(null).cast(StringType)));
    HoodieValidationException e = assertThrows(HoodieValidationException.class, () -> applyWithErrorTableEnabled(withErrors, columnFilter));
    assertTrue(e.getMessage().contains(ERROR_TABLE_CURRUPT_RECORD_COL_NAME));
  }

  private Dataset<Row> applyWithErrorTableEnabled(Dataset<Row> input, Transformer... transformers) {
    TypedProperties properties = new TypedProperties();
    properties.setProperty(ERROR_TABLE_ENABLED.key(), "true");
    return new ErrorTableAwareChainedTransformer(Arrays.asList(transformers)).apply(jsc(), spark(), input, properties);
  }

  private static void assertCorruptRecordColumnAllNull(Dataset<Row> transformed) {
    assertArrayEquals(new String[]{"foo", ERROR_TABLE_CURRUPT_RECORD_COL_NAME}, transformed.columns());
    assertEquals(2, transformed.filter(new Column(ERROR_TABLE_CURRUPT_RECORD_COL_NAME).isNull()).count());
  }

  private Dataset<Row> getTestDataset() {
    StructType schema = DataTypes.createStructType(
        new StructField[]{
            createStructField("foo", StringType, false)
        });
    Row r1 = RowFactory.create("100");
    Row r2 = RowFactory.create("200");
    return spark().sqlContext().createDataFrame(Arrays.asList(r1, r2), schema);
  }

  private Transformer getErrorEventHandlerTransformer() {
    return (jsc, sparkSession, dataset, properties) -> {
      boolean isErrorTableEnabledInTransformer = properties.getBoolean(ERROR_TABLE_ENABLED.key(), ERROR_TABLE_ENABLED.defaultValue());
      if (isErrorTableEnabledInTransformer) {
        dataset = dataset.withColumn(ERROR_TABLE_CURRUPT_RECORD_COL_NAME, functions.when(new Column(ERROR_TABLE_CURRUPT_RECORD_COL_NAME)
                .isNull(),
            functions.lit("true")
        ).otherwise(new Column(ERROR_TABLE_CURRUPT_RECORD_COL_NAME)));
      }
      return dataset;
    };
  }

  private Transformer getErrorRecordColumnDropTransformer() {
    return (jsc, sparkSession, dataset, properties) -> dataset.select("foo");
  }

  @ParameterizedTest
  @ValueSource(strings = {
      // empty identifier
      ":org.apache.hudi.utilities.transform.FlatteningTransformer,T2:org.apache.hudi.utilities.transform.FlatteningTransformer",
      // same identifier
      "T1:org.apache.hudi.utilities.transform.FlatteningTransformer,T1:org.apache.hudi.utilities.transform.FlatteningTransformer",
      // Two colons in transformer config
      "T1::org.apache.hudi.utilities.transform.FlatteningTransformer",
      // either all transformers have identifier or none have
      "org.apache.hudi.utilities.transform.FlatteningTransformer,T1:org.apache.hudi.utilities.transform.FlatteningTransformer"
  })
  public void testErrorTableAwareChainedTransformerValidationFails(String transformerName) {
    assertThrows(HoodieTransformException.class,
        () -> new ErrorTableAwareChainedTransformer(Arrays.asList(transformerName.split(",")), Option::empty));
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "T1:org.apache.hudi.utilities.transform.FlatteningTransformer,T2:org.apache.hudi.utilities.transform.FlatteningTransformer",
      "T2:org.apache.hudi.utilities.transform.FlatteningTransformer,T1:org.apache.hudi.utilities.transform.FlatteningTransformer",
      "abc:org.apache.hudi.utilities.transform.FlatteningTransformer,def:org.apache.hudi.utilities.transform.FlatteningTransformer",
      "org.apache.hudi.utilities.transform.FlatteningTransformer,org.apache.hudi.utilities.transform.FlatteningTransformer"
  })
  public void testErrorTableAwareChainedTransformerValidationPasses(String transformerName) {
    ErrorTableAwareChainedTransformer transformer = new ErrorTableAwareChainedTransformer(Arrays.asList(transformerName.split(",")),
        Option::empty);
    assertNotNull(transformer);
  }
}

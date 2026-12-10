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

package org.apache.hudi.metadata.stats;

import org.apache.hudi.common.util.collection.Pair;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class TestValueMetadata {

  /**
   * Do not change how we encode decimal without
   * handling upgrade/downgrade and backwards compatibility
   */
  @Test
  public void testDecimalEncoding() {
    ValueMetadata.DecimalValueMetadata dm = ValueMetadata.DecimalMetadata.create(1,4);
    assertEquals("1,4", ValueMetadata.DecimalValueMetadata.encodeData(dm));
    dm = ValueMetadata.DecimalMetadata.create(12,4);
    assertEquals("12,4", ValueMetadata.DecimalValueMetadata.encodeData(dm));
    dm = ValueMetadata.DecimalMetadata.create(12,14);
    assertEquals("12,14", ValueMetadata.DecimalValueMetadata.encodeData(dm));
  }

  /**
   * Do not change how we encode decimal without
   * handling upgrade/downgrade and backwards compatibility
   */
  @Test
  public void testDecimalDecoding() {
    Pair<Integer, Integer> p = ValueMetadata.DecimalValueMetadata.decodeData("1,4");
    assertEquals(1, p.getLeft());
    assertEquals(4, p.getRight());
    p = ValueMetadata.DecimalValueMetadata.decodeData("12,4");
    assertEquals(12, p.getLeft());
    assertEquals(4, p.getRight());
    p = ValueMetadata.DecimalValueMetadata.decodeData("12,14");
    assertEquals(12, p.getLeft());
    assertEquals(14, p.getRight());
  }

  @Test
  public void testCanBound() {
    ValueMetadata intType = new ValueMetadata(ValueType.INT);
    ValueMetadata stringType = new ValueMetadata(ValueType.STRING);
    ValueMetadata decimalType = ValueMetadata.DecimalMetadata.create(10, 2);
    // the type did not change, or was widened
    assertTrue(stringType.canBound(stringType));
    assertTrue(intType.canBound(new ValueMetadata(ValueType.LONG)));
    assertTrue(new ValueMetadata(ValueType.FLOAT).canBound(new ValueMetadata(ValueType.DOUBLE)));
    assertTrue(new ValueMetadata(ValueType.LONG).canBound(new ValueMetadata(ValueType.DOUBLE)));
    assertTrue(intType.canBound(new ValueMetadata(ValueType.FLOAT)));
    assertTrue(intType.canBound(new ValueMetadata(ValueType.DOUBLE)));
    assertTrue(new ValueMetadata(ValueType.LONG).canBound(new ValueMetadata(ValueType.FLOAT)));
    assertTrue(new ValueMetadata(ValueType.TIMESTAMP_MILLIS).canBound(new ValueMetadata(ValueType.TIMESTAMP_MICROS)));
    assertTrue(new ValueMetadata(ValueType.TIMESTAMP_MILLIS).canBound(new ValueMetadata(ValueType.TIMESTAMP_NANOS)));
    assertTrue(new ValueMetadata(ValueType.TIMESTAMP_MICROS).canBound(new ValueMetadata(ValueType.TIMESTAMP_NANOS)));
    assertTrue(new ValueMetadata(ValueType.LOCAL_TIMESTAMP_MILLIS).canBound(new ValueMetadata(ValueType.LOCAL_TIMESTAMP_MICROS)));
    assertTrue(new ValueMetadata(ValueType.LOCAL_TIMESTAMP_MILLIS).canBound(new ValueMetadata(ValueType.LOCAL_TIMESTAMP_NANOS)));
    assertTrue(new ValueMetadata(ValueType.LOCAL_TIMESTAMP_MICROS).canBound(new ValueMetadata(ValueType.LOCAL_TIMESTAMP_NANOS)));
    assertTrue(ValueMetadata.NULL_METADATA.canBound(intType));
    assertTrue(decimalType.canBound(ValueMetadata.DecimalMetadata.create(14, 4)));
    assertTrue(ValueMetadata.V1EmptyMetadata.get().canBound(stringType));
    // the values have another order, or no conversion
    assertFalse(intType.canBound(stringType));
    assertFalse(new ValueMetadata(ValueType.DATE).canBound(stringType));
    assertFalse(decimalType.canBound(stringType));
    assertFalse(intType.canBound(decimalType));
    assertFalse(stringType.canBound(decimalType));
    assertFalse(stringType.canBound(new ValueMetadata(ValueType.DATE)));
    assertFalse(ValueMetadata.DecimalMetadata.create(14, 4).canBound(decimalType));
    // a column dropped and added again with another type, or a narrowed one
    assertFalse(stringType.canBound(intType));
    assertFalse(new ValueMetadata(ValueType.DATE).canBound(new ValueMetadata(ValueType.LONG)));
    assertFalse(new ValueMetadata(ValueType.DOUBLE).canBound(intType));
    assertFalse(new ValueMetadata(ValueType.LONG).canBound(intType));
    assertFalse(new ValueMetadata(ValueType.BOOLEAN).canBound(intType));
    assertFalse(new ValueMetadata(ValueType.TIMESTAMP_MICROS).canBound(new ValueMetadata(ValueType.TIMESTAMP_MILLIS)));
    assertFalse(new ValueMetadata(ValueType.TIMESTAMP_MILLIS).canBound(new ValueMetadata(ValueType.LOCAL_TIMESTAMP_MICROS)));
  }
}

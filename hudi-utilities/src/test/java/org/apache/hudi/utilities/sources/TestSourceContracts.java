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

package org.apache.hudi.utilities.sources;

import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.exception.HoodieException;

import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TestSourceContracts {

  /** A source class without a contract whose static initializer fails: resolving its contract must not initialize it. */
  public abstract static class UninitializableSource extends JsonDFSSource {
    static final int VALUE = fail();

    private UninitializableSource() {
      super(null, null, null, null);
    }
  }

  /** A source class declaring {@link MarkingContract} whose static initializer fails. */
  @WithSourceContract(MarkingContract.class)
  public abstract static class DeclaringSource extends JsonDFSSource {
    static final int VALUE = fail();

    private DeclaringSource() {
      super(null, null, null, null);
    }
  }

  /** A subclass of a source that declares a contract. */
  public abstract static class DeclaringSubclass extends DeclaringSource {
    private DeclaringSubclass() {
      super();
    }
  }

  /** A source declaring a contract that refuses every job. */
  @WithSourceContract(RefusingContract.class)
  public abstract static class RefusedSource extends JsonDFSSource {
    private RefusedSource() {
      super(null, null, null, null);
    }
  }

  /** A source declaring a contract that has no public no-arg constructor. */
  @WithSourceContract(NoDefaultConstructorContract.class)
  public abstract static class MisdeclaredSource extends JsonDFSSource {
    private MisdeclaredSource() {
      super(null, null, null, null);
    }
  }

  private static int fail() {
    throw new IllegalStateException("initialized");
  }

  /** A contract that marks the properties it prepares. */
  public static final class MarkingContract implements SourceContract {
    @Override
    public TypedProperties prepareJobProperties(TypedProperties props) {
      TypedProperties prepared = TypedProperties.copy(props);
      prepared.setProperty("hoodie.test.prepared", "true");
      return prepared;
    }
  }

  /** A contract that refuses the job when it is built. */
  public static final class RefusingContract implements SourceContract {
    public RefusingContract() {
      throw new IllegalArgumentException("refused");
    }

    @Override
    public TypedProperties prepareJobProperties(TypedProperties props) {
      return props;
    }
  }

  /** A contract without a public no-arg constructor. */
  public static final class NoDefaultConstructorContract implements SourceContract {
    public NoDefaultConstructorContract(TypedProperties props) {
    }

    @Override
    public TypedProperties prepareJobProperties(TypedProperties props) {
      return props;
    }
  }

  @Test
  void sourceWithoutADeclaredContractOrUnknownHasNone() {
    TypedProperties props = new TypedProperties();
    for (String source : new String[] {null, "", " ", "missing.Source", JsonDFSSource.class.getName(),
        UninitializableSource.class.getName()}) {
      assertSame(SourceContracts.NONE, SourceContracts.forSource(source), String.valueOf(source));
    }
  }

  @Test
  void noContractKeepsTheJobAsConfigured() {
    SourceContract contract = SourceContracts.NONE;
    TypedProperties props = new TypedProperties();
    props.setProperty("k", "v");
    List<String> chain = Collections.singletonList("user.Transformer");
    assertSame(props, contract.prepareJobProperties(props));
    assertSame(chain, contract.resolveTransformerChain(chain));
    assertNull(contract.resolveTransformerChain(null));
    assertTrue(contract.getAdditionalTableProperties().isEmpty());
    contract.validateTargetTable("/tmp/table", null);
    contract.validatePreparedJob(null, null, chain, props, Option.empty(), Option.empty());
    assertEquals("v", props.getString("k"));
  }

  @Test
  void declaringSourceAndSubclassResolveWithoutInitialization() {
    TypedProperties props = new TypedProperties();
    for (Class<?> source : new Class<?>[] {DeclaringSource.class, DeclaringSubclass.class}) {
      SourceContract contract = SourceContracts.forSource(" " + source.getName() + " ");
      assertTrue(contract instanceof MarkingContract, source.getName());
      assertNotSame(contract, SourceContracts.forSource(source.getName()), "each job gets its own contract");
      assertEquals("true", contract.prepareJobProperties(props).getString("hoodie.test.prepared"));
      assertFalse(props.containsKey("hoodie.test.prepared"), "the caller's properties are not changed");
    }
    assertSame(SourceContracts.NONE, SourceContracts.forSource(JsonDFSSource.class.getName()),
        "a subclass's contract does not cover its superclass");
  }

  @Test
  void contractFailingToBuildPropagatesAsThrown() {
    IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
        () -> SourceContracts.forSource(RefusedSource.class.getName()));
    assertEquals("refused", refused.getMessage());
  }

  @Test
  void contractWithoutANoArgConstructorIsAConfigurationError() {
    HoodieException error = assertThrows(HoodieException.class,
        () -> SourceContracts.forSource(MisdeclaredSource.class.getName()));
    assertTrue(error.getMessage().contains(MisdeclaredSource.class.getName()), error.getMessage());
    assertTrue(error.getMessage().contains(NoDefaultConstructorContract.class.getName()), error.getMessage());
    assertTrue(error.getMessage().contains("public no-arg constructor"), error.getMessage());
  }
}

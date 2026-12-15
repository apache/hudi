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

import org.apache.hudi.exception.HoodieMetadataException;

import org.apache.avro.Schema;
import org.apache.avro.io.BinaryDecoder;
import org.apache.avro.io.ResolvingDecoder;

import java.io.IOException;

/**
 * Positions the resolving decoder of the stored bytes of a metadata index entry inside the entry. The decoders of
 * the entries read the metadata record through a schema of one field, the entry or null.
 */
public final class MetadataEntryDecoding {

  private MetadataEntryDecoding() {
  }

  /**
   * Configures the resolver over the bytes of a metadata record and reads the branch of its entry: true where the
   * record holds the entry, whose fields come next, and false, with the null read, where it does not.
   *
   * @param entryOrNull the schema of the one field of the reader schema of the resolver.
   */
  public static boolean enterEntry(ResolvingDecoder resolver, BinaryDecoder bytes, Schema entryOrNull) throws IOException {
    resolver.configure(bytes);
    resolver.readFieldOrder();
    if (entryOrNull.getTypes().get(resolver.readIndex()).getType() == Schema.Type.NULL) {
      resolver.readNull();
      return false;
    }
    return true;
  }

  /** {@link #enterEntry}, failing where the record holds no entry of the given kind. */
  public static void enterRequiredEntry(ResolvingDecoder resolver, BinaryDecoder bytes, Schema entryOrNull, String entryKind) throws IOException {
    if (!enterEntry(resolver, bytes, entryOrNull)) {
      throw new HoodieMetadataException("The metadata record is not a " + entryKind + " entry");
    }
  }
}

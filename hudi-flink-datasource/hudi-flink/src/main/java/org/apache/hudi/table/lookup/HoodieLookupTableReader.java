/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hudi.table.lookup;

import org.apache.hudi.common.function.SerializableSupplier;

import org.apache.flink.api.common.io.InputFormat;
import org.apache.flink.api.common.io.RichInputFormat;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.io.InputSplit;
import org.apache.flink.table.data.RowData;

import javax.annotation.Nullable;

import java.io.Closeable;
import java.io.IOException;
import java.io.Serializable;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.List;

import static org.apache.hudi.common.util.CloseableUtils.closeSuppressing;

/**
 * Hudi look up table reader.
 */
public class HoodieLookupTableReader implements Serializable, Closeable {
  private static final long serialVersionUID = 1L;

  private final SerializableSupplier<InputFormat<RowData, ?>> inputFormatSupplier;
  private final Configuration conf;
  private final List<InputSplit> providedSplits;

  private InputFormat inputFormat;

  private Deque<InputSplit> pendingSplits;
  private boolean splitOpen;

  public HoodieLookupTableReader(SerializableSupplier<InputFormat<RowData, ?>> inputFormatSupplier, Configuration conf) {
    this(inputFormatSupplier, conf, null);
  }

  /**
   * Creates a reader over the given splits. The splits are pinned by the caller so every subtask
   * reads the same snapshot instead of resolving splits independently.
   */
  public HoodieLookupTableReader(
      SerializableSupplier<InputFormat<RowData, ?>> inputFormatSupplier,
      Configuration conf,
      @Nullable List<InputSplit> splits) {
    this.inputFormatSupplier = inputFormatSupplier;
    this.conf = conf;
    this.providedSplits = splits == null ? null : new ArrayList<>(splits);
  }

  public void open() throws IOException {
    close();
    this.inputFormat = inputFormatSupplier.get();
    try {
      inputFormat.configure(conf);
      this.pendingSplits = providedSplits == null
          ? new ArrayDeque<>(Arrays.asList(inputFormat.createInputSplits(1)))
          : new ArrayDeque<>(providedSplits);
      ((RichInputFormat) inputFormat).openInputFormat();
      if (!pendingSplits.isEmpty()) {
        // Mark the split as open before opening it: a format may acquire resources and then
        // throw, and the cleanup path still needs to call close().
        this.splitOpen = true;
        inputFormat.open(pendingSplits.removeFirst());
      }
    } catch (IOException | RuntimeException e) {
      closeSuppressing(this, e);
      throw e;
    }
  }

  @Nullable
  public RowData read(RowData reuse) throws IOException {
    if (inputFormat == null) {
      return null;
    }
    while (true) {
      if (splitOpen && !inputFormat.reachedEnd()) {
        return (RowData) inputFormat.nextRecord(reuse);
      }
      if (pendingSplits.isEmpty()) {
        if (splitOpen) {
          // Clear the flag before closing so a failed close cannot lead to a second close from
          // the caller's cleanup path.
          splitOpen = false;
          inputFormat.close();
        }
        return null;
      }
      if (splitOpen) {
        inputFormat.close();
        splitOpen = false;
      }
      this.splitOpen = true;
      try {
        inputFormat.open(pendingSplits.removeFirst());
      } catch (IOException | RuntimeException e) {
        closeSuppressing(this, e);
        throw e;
      }
    }
  }

  @Override
  public void close() throws IOException {
    InputFormat format = this.inputFormat;
    boolean wasSplitOpen = this.splitOpen;
    this.inputFormat = null;
    this.pendingSplits = null;
    this.splitOpen = false;
    if (format == null) {
      return;
    }

    if (format instanceof RichInputFormat) {
      try (Closeable ignored = ((RichInputFormat) format)::closeInputFormat) {
        if (wasSplitOpen) {
          format.close();
        }
      }
    } else if (wasSplitOpen) {
      format.close();
    }
  }
}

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

package org.apache.hudi.adapter;

import org.apache.flink.api.common.eventtime.TimestampAssignerSupplier;
import org.apache.flink.api.common.eventtime.WatermarkGeneratorSupplier;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.util.clock.RelativeClock;
import org.apache.flink.util.clock.SystemClock;

/**
 * Adapter for the context a {@link org.apache.flink.api.common.eventtime.WatermarkStrategy} needs
 * to create its timestamp assigner and watermark generator outside of Flink's source operator.
 */
public class WatermarkStrategyContextAdapter
    implements WatermarkGeneratorSupplier.Context, TimestampAssignerSupplier.Context {
  private final MetricGroup metricGroup;

  public WatermarkStrategyContextAdapter(MetricGroup metricGroup) {
    this.metricGroup = metricGroup;
  }

  @Override
  public MetricGroup getMetricGroup() {
    return metricGroup;
  }

  @Override
  public RelativeClock getInputActivityClock() {
    // Only idleness detection reads this clock, and idleness signals are not forwarded by the
    // callers of this adapter.
    return SystemClock.getInstance();
  }
}

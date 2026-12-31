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

package org.apache.hudi.client.embedded;

import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.engine.HoodieEngineContext;
import org.apache.hudi.common.engine.HoodieLocalEngineContext;
import org.apache.hudi.common.table.marker.MarkerType;
import org.apache.hudi.common.table.view.FileSystemViewStorageConfig;
import org.apache.hudi.common.testutils.HoodieCommonTestHarness;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.timeline.service.TimelineService;

import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import static org.apache.hudi.common.testutils.HoodieTestUtils.getDefaultStorageConf;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * These tests are mainly focused on testing the creation and reuse of the embedded timeline server.
 */
public class TestEmbeddedTimelineService extends HoodieCommonTestHarness {

  @Test
  public void timelineServiceIdentifierConsidersAllFieldsWhenHostIsNull() {
    EmbeddedTimelineService.TimelineServiceIdentifier identifier =
        new EmbeddedTimelineService.TimelineServiceIdentifier(null, MarkerType.DIRECT, true, false, false);
    EmbeddedTimelineService.TimelineServiceIdentifier sameIdentifier =
        new EmbeddedTimelineService.TimelineServiceIdentifier(null, MarkerType.DIRECT, true, false, false);

    assertEquals(identifier, sameIdentifier);
    assertEquals(identifier.hashCode(), sameIdentifier.hashCode());
    assertNotEquals(identifier,
        new EmbeddedTimelineService.TimelineServiceIdentifier(null, MarkerType.TIMELINE_SERVER_BASED, true, false, false));
    assertNotEquals(identifier,
        new EmbeddedTimelineService.TimelineServiceIdentifier(null, MarkerType.DIRECT, false, false, false));
    assertNotEquals(identifier,
        new EmbeddedTimelineService.TimelineServiceIdentifier(null, MarkerType.DIRECT, true, true, false));
    assertNotEquals(identifier,
        new EmbeddedTimelineService.TimelineServiceIdentifier(null, MarkerType.DIRECT, true, false, true));
  }

  @Test
  public void embeddedTimelineServiceReused() throws Exception {
    HoodieEngineContext engineContext = new HoodieLocalEngineContext(getDefaultStorageConf());
    HoodieWriteConfig writeConfig1 = HoodieWriteConfig.newBuilder()
        .withPath(tempDir.resolve("table1").toString())
        .withEmbeddedTimelineServerEnabled(true)
        .withEmbeddedTimelineServerReuseEnabled(true)
        .build();
    EmbeddedTimelineService.TimelineServiceCreator mockCreator = Mockito.mock(EmbeddedTimelineService.TimelineServiceCreator.class);
    TimelineService mockService = Mockito.mock(TimelineService.class);
    when(mockCreator.create(any(), any(), any())).thenReturn(mockService);
    when(mockService.startService(anyString())).thenReturn(123);
    EmbeddedTimelineService service1 = EmbeddedTimelineService.getOrStartEmbeddedTimelineService(engineContext, null, writeConfig1, mockCreator);

    HoodieWriteConfig writeConfig2 = HoodieWriteConfig.newBuilder()
        .withPath(tempDir.resolve("table2").toString())
        .withEmbeddedTimelineServerEnabled(true)
        .withEmbeddedTimelineServerReuseEnabled(true)
        .withFileSystemViewConfig(FileSystemViewStorageConfig.newBuilder()
            .withRemoteTimelineClientRetry(true)
            .build())
        .build();
    EmbeddedTimelineService.TimelineServiceCreator mockCreator2 = Mockito.mock(EmbeddedTimelineService.TimelineServiceCreator.class);
    // do not mock the create method since that should never be called
    EmbeddedTimelineService service2 = EmbeddedTimelineService.getOrStartEmbeddedTimelineService(engineContext, null, writeConfig2, mockCreator2);
    assertSame(service1, service2);

    // Test client properties are not overridden
    assertFalse(service1.getRemoteFileSystemViewConfig(writeConfig1).isRemoteTimelineClientRetryEnabled());
    assertTrue(service1.getRemoteFileSystemViewConfig(writeConfig2).isRemoteTimelineClientRetryEnabled());

    // test shutdown happens after the last path is removed
    service1.stopForBasePath(writeConfig2.getBasePath());
    verify(mockService, never()).close();
    verify(mockService, times(1)).unregisterBasePath(writeConfig2.getBasePath());

    service2.stopForBasePath(writeConfig1.getBasePath());
    verify(mockService, times(1)).unregisterBasePath(writeConfig1.getBasePath());
    verify(mockService, times(1)).close();
  }

  @Test
  public void embeddedTimelineServiceReusedForSameBasePathStaysUpUntilLastClientStops() throws Exception {
    HoodieEngineContext engineContext = new HoodieLocalEngineContext(getDefaultStorageConf());
    String basePath = tempDir.resolve("shared_table").toString();
    HoodieWriteConfig writeConfig1 = HoodieWriteConfig.newBuilder()
        .withPath(basePath)
        .withEmbeddedTimelineServerEnabled(true)
        .withEmbeddedTimelineServerReuseEnabled(true)
        .build();
    EmbeddedTimelineService.TimelineServiceCreator mockCreator = Mockito.mock(EmbeddedTimelineService.TimelineServiceCreator.class);
    TimelineService mockService = Mockito.mock(TimelineService.class);
    when(mockCreator.create(any(), any(), any())).thenReturn(mockService);
    when(mockService.startService(anyString())).thenReturn(321);
    EmbeddedTimelineService service1 = EmbeddedTimelineService.getOrStartEmbeddedTimelineService(engineContext, null, writeConfig1, mockCreator);

    // a second writer of the same table in the same JVM, e.g. a batch write next to a streaming query
    HoodieWriteConfig writeConfig2 = HoodieWriteConfig.newBuilder()
        .withPath(basePath)
        .withEmbeddedTimelineServerEnabled(true)
        .withEmbeddedTimelineServerReuseEnabled(true)
        .build();
    EmbeddedTimelineService.TimelineServiceCreator mockCreator2 = Mockito.mock(EmbeddedTimelineService.TimelineServiceCreator.class);
    EmbeddedTimelineService service2 = EmbeddedTimelineService.getOrStartEmbeddedTimelineService(engineContext, null, writeConfig2, mockCreator2);
    assertSame(service1, service2);

    // the first writer finishing must not stop the server or drop the table's view while the other still uses it
    service2.stopForBasePath(basePath);
    verify(mockService, never()).close();
    verify(mockService, never()).unregisterBasePath(basePath);

    // a third writer of the same table still gets the running server
    EmbeddedTimelineService service3 = EmbeddedTimelineService.getOrStartEmbeddedTimelineService(engineContext, null, writeConfig2, mockCreator2);
    assertSame(service1, service3);
    verify(mockCreator2, never()).create(any(), any(), any());

    service3.stopForBasePath(basePath);
    verify(mockService, never()).close();

    service1.stopForBasePath(basePath);
    verify(mockService, times(1)).unregisterBasePath(basePath);
    verify(mockService, times(1)).close();
  }

  @Test
  public void embeddedTimelineServiceCreatedForDifferentMetadataConfig() throws Exception {
    HoodieEngineContext engineContext = new HoodieLocalEngineContext(getDefaultStorageConf());
    HoodieWriteConfig writeConfig1 = HoodieWriteConfig.newBuilder()
        .withPath(tempDir.resolve("table1").toString())
        .withEmbeddedTimelineServerEnabled(true)
        .withEmbeddedTimelineServerReuseEnabled(true)
        .build();
    EmbeddedTimelineService.TimelineServiceCreator mockCreator = Mockito.mock(EmbeddedTimelineService.TimelineServiceCreator.class);
    TimelineService mockService = Mockito.mock(TimelineService.class);
    when(mockCreator.create(any(), any(), any())).thenReturn(mockService);
    when(mockService.startService(anyString())).thenReturn(321);
    EmbeddedTimelineService service1 = EmbeddedTimelineService.getOrStartEmbeddedTimelineService(engineContext, null, writeConfig1, mockCreator);

    HoodieWriteConfig writeConfig2 = HoodieWriteConfig.newBuilder()
        .withPath(tempDir.resolve("table2").toString())
        .withEmbeddedTimelineServerEnabled(true)
        .withEmbeddedTimelineServerReuseEnabled(true)
        .withMetadataConfig(HoodieMetadataConfig.newBuilder()
            .enable(false)
            .build())
        .build();
    EmbeddedTimelineService.TimelineServiceCreator mockCreator2 = Mockito.mock(EmbeddedTimelineService.TimelineServiceCreator.class);
    TimelineService mockService2 = Mockito.mock(TimelineService.class);
    when(mockCreator2.create(any(), any(), any())).thenReturn(mockService2);
    when(mockService2.startService(anyString())).thenReturn(456);
    EmbeddedTimelineService service2 = EmbeddedTimelineService.getOrStartEmbeddedTimelineService(engineContext, null, writeConfig2, mockCreator2);
    assertNotSame(service1, service2);

    // test shutdown happens immediately since each server has only one path associated with it
    service1.stopForBasePath(writeConfig1.getBasePath());
    verify(mockService, times(1)).close();

    service2.stopForBasePath(writeConfig2.getBasePath());
    verify(mockService2, times(1)).close();
  }

  @Test
  public void embeddedTimelineServerNotReusedIfReuseDisabled() throws Exception {
    HoodieEngineContext engineContext = new HoodieLocalEngineContext(getDefaultStorageConf());
    HoodieWriteConfig writeConfig1 = HoodieWriteConfig.newBuilder()
        .withPath(tempDir.resolve("table1").toString())
        .withEmbeddedTimelineServerEnabled(true)
        .withEmbeddedTimelineServerReuseEnabled(true)
        .build();
    EmbeddedTimelineService.TimelineServiceCreator mockCreator = Mockito.mock(EmbeddedTimelineService.TimelineServiceCreator.class);
    TimelineService mockService = Mockito.mock(TimelineService.class);
    when(mockCreator.create(any(), any(), any())).thenReturn(mockService);
    when(mockService.startService(anyString())).thenReturn(789);
    EmbeddedTimelineService service1 = EmbeddedTimelineService.getOrStartEmbeddedTimelineService(engineContext, null, writeConfig1, mockCreator);

    HoodieWriteConfig writeConfig2 = HoodieWriteConfig.newBuilder()
        .withPath(tempDir.resolve("table2").toString())
        .withEmbeddedTimelineServerEnabled(true)
        .withEmbeddedTimelineServerReuseEnabled(false)
        .build();
    EmbeddedTimelineService.TimelineServiceCreator mockCreator2 = Mockito.mock(EmbeddedTimelineService.TimelineServiceCreator.class);
    TimelineService mockService2 = Mockito.mock(TimelineService.class);
    when(mockCreator2.create(any(), any(), any())).thenReturn(mockService2);
    when(mockService2.startService(anyString())).thenReturn(987);
    EmbeddedTimelineService service2 = EmbeddedTimelineService.getOrStartEmbeddedTimelineService(engineContext, null, writeConfig2, mockCreator2);
    assertNotSame(service1, service2);

    // test shutdown happens immediately since each server has only one path associated with it
    service1.stopForBasePath(writeConfig1.getBasePath());
    verify(mockService, times(1)).unregisterBasePath(writeConfig1.getBasePath());
    verify(mockService, times(1)).close();

    service2.stopForBasePath(writeConfig2.getBasePath());
    verify(mockService2, times(1)).unregisterBasePath(writeConfig2.getBasePath());
    verify(mockService2, times(1)).close();
  }

  @Test
  public void embeddedTimelineServerIsNotReusedAfterStopped() throws Exception {
    HoodieEngineContext engineContext = new HoodieLocalEngineContext(getDefaultStorageConf());
    HoodieWriteConfig writeConfig1 = HoodieWriteConfig.newBuilder()
        .withPath(tempDir.resolve("table1").toString())
        .withEmbeddedTimelineServerEnabled(true)
        .withEmbeddedTimelineServerReuseEnabled(true)
        .build();
    EmbeddedTimelineService.TimelineServiceCreator mockCreator = Mockito.mock(EmbeddedTimelineService.TimelineServiceCreator.class);
    TimelineService mockService = Mockito.mock(TimelineService.class);
    when(mockCreator.create(any(), any(), any())).thenReturn(mockService);
    when(mockService.startService(anyString())).thenReturn(555);
    EmbeddedTimelineService service1 = EmbeddedTimelineService.getOrStartEmbeddedTimelineService(engineContext, null, writeConfig1, mockCreator);

    service1.stopForBasePath(writeConfig1.getBasePath());

    HoodieWriteConfig writeConfig2 = HoodieWriteConfig.newBuilder()
        .withPath(tempDir.resolve("table2").toString())
        .withEmbeddedTimelineServerEnabled(true)
        .withEmbeddedTimelineServerReuseEnabled(true)
        .build();
    EmbeddedTimelineService.TimelineServiceCreator mockCreator2 = Mockito.mock(EmbeddedTimelineService.TimelineServiceCreator.class);
    TimelineService mockService2 = Mockito.mock(TimelineService.class);
    when(mockCreator2.create(any(), any(), any())).thenReturn(mockService2);
    when(mockService2.startService(anyString())).thenReturn(111);
    EmbeddedTimelineService service2 = EmbeddedTimelineService.getOrStartEmbeddedTimelineService(engineContext, null, writeConfig2, mockCreator2);
    // a new service will be started since the original was shutdown already
    assertNotSame(service1, service2);

    // test shutdown happens immediately since each server has only one path associated with it
    service1.stopForBasePath(writeConfig1.getBasePath());
    verify(mockService, times(1)).unregisterBasePath(writeConfig1.getBasePath());
    verify(mockService, times(1)).close();

    service2.stopForBasePath(writeConfig2.getBasePath());
    verify(mockService2, times(1)).unregisterBasePath(writeConfig2.getBasePath());
    verify(mockService2, times(1)).close();
  }

  /**
   * A timeline service whose close() throws must still leave this instance releasable.
   *
   * <p>The discriminating input is a TimelineService that throws from close(): the rows returned
   * and the number of services created are identical either way, so only the state left behind
   * after a failed close separates the two behaviours. Before the guard, the throw propagated out
   * of stopForBasePath and left `server` non-null, so the instance could never be closed.
   */
  @Test
  public void stopForBasePathReleasesServerWhenCloseThrows() throws Exception {
    HoodieEngineContext engineContext = new HoodieLocalEngineContext(getDefaultStorageConf());
    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withPath(tempDir.resolve("table_close_throws").toString())
        .withEmbeddedTimelineServerEnabled(true)
        .build();
    EmbeddedTimelineService.TimelineServiceCreator mockCreator =
        Mockito.mock(EmbeddedTimelineService.TimelineServiceCreator.class);
    TimelineService mockService = Mockito.mock(TimelineService.class);
    when(mockCreator.create(any(), any(), any())).thenReturn(mockService);
    when(mockService.startService(anyString())).thenReturn(456);
    doThrow(new RuntimeException("jetty refused to stop")).when(mockService).close();

    EmbeddedTimelineService service = EmbeddedTimelineService.getOrStartEmbeddedTimelineService(
        engineContext, null, writeConfig, mockCreator);

    // The failing close must not escape.
    assertDoesNotThrow(() -> service.stopForBasePath(writeConfig.getBasePath()));
    verify(mockService, times(1)).close();

    // And the reference must have been released, so a second stop does not re-enter the close
    // branch. Without the guard `server` is still set here and close() would be called again.
    assertDoesNotThrow(() -> service.stopForBasePath(writeConfig.getBasePath()));
    verify(mockService, times(1)).close();
  }

  /**
   * One server that fails to close must not abandon the others in the registry.
   *
   * <p>Discriminating input: two registered services where the close of one throws. Before the
   * guard the forEach aborted on the first throw, so the second server was never closed and
   * RUNNING_SERVICES was never cleared.
   */
  @Test
  public void shutdownAllContinuesPastAFailingServer() throws Exception {
    HoodieEngineContext engineContext = new HoodieLocalEngineContext(getDefaultStorageConf());
    HoodieWriteConfig throwingConfig = HoodieWriteConfig.newBuilder()
        .withPath(tempDir.resolve("table_throwing").toString())
        .withEmbeddedTimelineServerEnabled(true)
        .withEmbeddedTimelineServerReuseEnabled(true)
        .withMetadataConfig(HoodieMetadataConfig.newBuilder().enable(true).build())
        .build();
    EmbeddedTimelineService.TimelineServiceCreator throwingCreator =
        Mockito.mock(EmbeddedTimelineService.TimelineServiceCreator.class);
    TimelineService throwingService = Mockito.mock(TimelineService.class);
    when(throwingCreator.create(any(), any(), any())).thenReturn(throwingService);
    when(throwingService.startService(anyString())).thenReturn(654);
    doThrow(new RuntimeException("jetty refused to stop")).when(throwingService).close();
    EmbeddedTimelineService.getOrStartEmbeddedTimelineService(
        engineContext, null, throwingConfig, throwingCreator);

    // A different identifier, so this lands as a separate entry in RUNNING_SERVICES.
    HoodieWriteConfig healthyConfig = HoodieWriteConfig.newBuilder()
        .withPath(tempDir.resolve("table_healthy").toString())
        .withEmbeddedTimelineServerEnabled(true)
        .withEmbeddedTimelineServerReuseEnabled(true)
        .withMetadataConfig(HoodieMetadataConfig.newBuilder().enable(false).build())
        .build();
    EmbeddedTimelineService.TimelineServiceCreator healthyCreator =
        Mockito.mock(EmbeddedTimelineService.TimelineServiceCreator.class);
    TimelineService healthyService = Mockito.mock(TimelineService.class);
    when(healthyCreator.create(any(), any(), any())).thenReturn(healthyService);
    when(healthyService.startService(anyString())).thenReturn(655);
    EmbeddedTimelineService.getOrStartEmbeddedTimelineService(
        engineContext, null, healthyConfig, healthyCreator);

    assertDoesNotThrow(EmbeddedTimelineService::shutdownAllTimelineServers);

    // Both were attempted regardless of iteration order.
    verify(throwingService, times(1)).close();
    verify(healthyService, times(1)).close();
  }
}

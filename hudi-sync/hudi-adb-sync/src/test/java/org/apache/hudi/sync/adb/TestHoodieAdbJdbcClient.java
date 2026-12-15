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

package org.apache.hudi.sync.adb;

import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.exception.HoodieException;

import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.mockito.MockedStatic;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Arrays;
import java.util.Collections;
import java.util.Properties;

import static org.apache.hudi.sync.adb.AdbSyncConfig.ADB_SYNC_JDBC_URL;
import static org.apache.hudi.sync.adb.AdbSyncConfig.ADB_SYNC_PASS;
import static org.apache.hudi.sync.adb.AdbSyncConfig.ADB_SYNC_USER;
import static org.apache.hudi.sync.common.HoodieSyncConfig.META_SYNC_BASE_PATH;
import static org.apache.hudi.sync.common.HoodieSyncConfig.META_SYNC_DATABASE_NAME;
import static org.apache.hudi.sync.common.HoodieSyncConfig.META_SYNC_PARTITION_FIELDS;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class TestHoodieAdbJdbcClient {

  private final Connection connection = mock(Connection.class);
  private final PreparedStatement statement = mock(PreparedStatement.class);

  @Test
  void testAddPartitionsWithApostrophe() throws SQLException {
    try (HoodieAdbJdbcClient client = createClient("country,city")) {
      client.addPartitionsToTable("trips", Arrays.asList("US/O'Fallon", "US/Austin"));
    }

    verify(connection).prepareStatement("alter table `db`.`trips` add if not exists"
        + " partition (`country`=?,`city`=?) location ?"
        + " partition (`country`=?,`city`=?) location ?");
    verify(statement).setString(1, "US");
    verify(statement).setString(2, "O'Fallon");
    verify(statement).setString(3, "oss://bucket/trips/US/O'Fallon/");
    verify(statement).setString(4, "US");
    verify(statement).setString(5, "Austin");
    verify(statement).setString(6, "oss://bucket/trips/US/Austin/");
    verify(statement).execute();
    verify(statement).close();
  }

  @Test
  void testUpdateRebindsValuesAndLocationForEachPartition() throws SQLException {
    Statement useDatabase = mock(Statement.class);
    when(connection.createStatement()).thenReturn(useDatabase);
    try (HoodieAdbJdbcClient client = createClient("country,city")) {
      client.updatePartitionsToTable("trips", Arrays.asList("country=US/city=A\\B'C", "country=CA/city=Ottawa"));
    }

    InOrder order = inOrder(useDatabase, connection, statement);
    order.verify(useDatabase).execute("use `db`");
    order.verify(connection).prepareStatement("alter table `trips` add if not exists"
        + " partition (`country`=?,`city`=?) location ?");
    order.verify(statement).setString(1, "US");
    order.verify(statement).setString(2, "A\\B'C");
    order.verify(statement).setString(3, "oss://bucket/trips/country=US/city=A\\B'C/");
    order.verify(statement).execute();
    order.verify(statement).setString(1, "CA");
    order.verify(statement).setString(2, "Ottawa");
    order.verify(statement).setString(3, "oss://bucket/trips/country=CA/city=Ottawa/");
    order.verify(statement).execute();
    order.verify(statement).close();
  }

  @Test
  void testQuotePartitionFieldNames() throws SQLException {
    try (HoodieAdbJdbcClient client = createClient("order,city`name")) {
      client.addPartitionsToTable("trips", Collections.singletonList("1/Austin"));
    }

    verify(connection).prepareStatement("alter table `db`.`trips` add if not exists"
        + " partition (`order`=?,`city``name`=?) location ?");
    verify(statement).execute();
  }

  @Test
  void testInvalidPartitionStopsUpdatesBeforeExecution() throws SQLException {
    try (HoodieAdbJdbcClient client = createClient("country,city")) {
      assertThrows(IllegalArgumentException.class,
          () -> client.updatePartitionsToTable("trips", Arrays.asList("US/Austin", "CA")));
      verifyNoInteractions(connection);
    }
  }

  @Test
  void testCloseStatementOnFailure() throws SQLException {
    SQLException failure = new SQLException("Execution failed");
    when(statement.execute()).thenThrow(failure);
    try (HoodieAdbJdbcClient client = createClient("city")) {
      HoodieException error = assertThrows(HoodieException.class,
          () -> client.addPartitionsToTable("trips", Collections.singletonList("Austin")));
      assertSame(failure, error.getCause());
      verify(statement).close();
    }
  }

  private HoodieAdbJdbcClient createClient(String partitionFields) throws SQLException {
    Properties props = new Properties();
    props.setProperty(META_SYNC_DATABASE_NAME.key(), "db");
    props.setProperty(META_SYNC_BASE_PATH.key(), "oss://bucket/trips");
    props.setProperty(META_SYNC_PARTITION_FIELDS.key(), partitionFields);
    props.setProperty(ADB_SYNC_JDBC_URL.key(), "jdbc:mock");
    props.setProperty(ADB_SYNC_USER.key(), "user");
    props.setProperty(ADB_SYNC_PASS.key(), "pass");

    when(connection.prepareStatement(anyString())).thenReturn(statement);
    try (MockedStatic<DriverManager> driverManager = mockStatic(DriverManager.class)) {
      driverManager.when(() -> DriverManager.getConnection("jdbc:mock", "user", "pass")).thenReturn(connection);
      return new HoodieAdbJdbcClient(new AdbSyncConfig(props), mock(HoodieTableMetaClient.class));
    }
  }
}

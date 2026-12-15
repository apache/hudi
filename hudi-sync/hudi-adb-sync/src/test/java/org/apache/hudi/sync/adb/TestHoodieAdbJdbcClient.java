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

import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import java.sql.Connection;
import java.sql.DriverManager;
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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class TestHoodieAdbJdbcClient {

  @Test
  void testAddPartitionsWithApostrophe() throws SQLException {
    Statement statement = mock(Statement.class);
    try (HoodieAdbJdbcClient client = createClient(statement, "country,city")) {
      client.addPartitionsToTable("trips", Arrays.asList("US/O'Fallon", "US/Austin"));
    }

    verify(statement).execute("alter table `db`.`trips` add if not exists"
        + " partition (`country`='US',`city`='O\\'Fallon') location 'oss://bucket/trips/US/O\\'Fallon/'"
        + " partition (`country`='US',`city`='Austin') location 'oss://bucket/trips/US/Austin/'");
  }

  @Test
  void testUpdatePartitionWithBackslashAndApostrophe() throws SQLException {
    Statement statement = mock(Statement.class);
    try (HoodieAdbJdbcClient client = createClient(statement, "country,city")) {
      client.updatePartitionsToTable("trips", Collections.singletonList("country=US/city=A\\B'C"));
    }

    verify(statement).execute("alter table `trips` add if not exists"
        + " partition (`country`='US',`city`='A\\\\B\\'C') location 'oss://bucket/trips/country=US/city=A\\\\B\\'C/'");
  }

  @Test
  void testQuotePartitionFieldNames() throws SQLException {
    Statement statement = mock(Statement.class);
    try (HoodieAdbJdbcClient client = createClient(statement, "order,city`name")) {
      client.addPartitionsToTable("trips", Collections.singletonList("1/Austin"));
    }

    verify(statement).execute("alter table `db`.`trips` add if not exists"
        + " partition (`order`='1',`city``name`='Austin') location 'oss://bucket/trips/1/Austin/'");
  }

  private HoodieAdbJdbcClient createClient(Statement statement, String partitionFields) throws SQLException {
    Properties props = new Properties();
    props.setProperty(META_SYNC_DATABASE_NAME.key(), "db");
    props.setProperty(META_SYNC_BASE_PATH.key(), "oss://bucket/trips");
    props.setProperty(META_SYNC_PARTITION_FIELDS.key(), partitionFields);
    props.setProperty(ADB_SYNC_JDBC_URL.key(), "jdbc:mock");
    props.setProperty(ADB_SYNC_USER.key(), "user");
    props.setProperty(ADB_SYNC_PASS.key(), "pass");

    Connection connection = mock(Connection.class);
    when(connection.createStatement()).thenReturn(statement);
    try (MockedStatic<DriverManager> driverManager = mockStatic(DriverManager.class)) {
      driverManager.when(() -> DriverManager.getConnection("jdbc:mock", "user", "pass")).thenReturn(connection);
      return new HoodieAdbJdbcClient(new AdbSyncConfig(props), mock(HoodieTableMetaClient.class));
    }
  }
}

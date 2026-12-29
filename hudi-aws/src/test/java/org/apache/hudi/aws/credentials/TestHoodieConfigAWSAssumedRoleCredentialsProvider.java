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

package org.apache.hudi.aws.credentials;

import org.apache.hudi.config.HoodieAWSConfig;

import org.junit.jupiter.api.Test;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProviderChain;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.sts.StsClient;
import software.amazon.awssdk.services.sts.model.AssumeRoleRequest;
import software.amazon.awssdk.services.sts.model.AssumeRoleResponse;
import software.amazon.awssdk.services.sts.model.Credentials;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class TestHoodieConfigAWSAssumedRoleCredentialsProvider {

  private static final String ROLE_ARN = "arn:aws:iam::123456789012:role/test-assumed-role";

  @Test
  public void testBlankExternalIdAndSessionNameTreatedAsUnset() {
    for (String blank : new String[] {null, "", "  "}) {
      AssumeRoleRequest request = HoodieConfigAWSAssumedRoleCredentialsProvider.buildAssumeRoleRequest(props(blank, blank));
      assertNull(request.externalId());
      assertEquals(HoodieAWSConfig.AWS_ASSUME_ROLE_SESSION_NAME.defaultValue(), request.roleSessionName());
    }

    AssumeRoleRequest request = HoodieConfigAWSAssumedRoleCredentialsProvider.buildAssumeRoleRequest(props("ext-1", "session-1"));
    assertEquals(ROLE_ARN, request.roleArn());
    assertEquals("ext-1", request.externalId());
    assertEquals("session-1", request.roleSessionName());
  }

  @Test
  public void testEachProviderAssumesRoleWithItsOwnStsClient() {
    StsClient stsClientA = mockStsClient();
    StsClient stsClientB = mockStsClient();
    Properties props = props("ext-1", "session-1");

    try (HoodieConfigAWSAssumedRoleCredentialsProvider providerA = new HoodieConfigAWSAssumedRoleCredentialsProvider(props, stsClientA)) {
      providerA.resolveCredentials();
    }
    try (HoodieConfigAWSAssumedRoleCredentialsProvider providerB = new HoodieConfigAWSAssumedRoleCredentialsProvider(props, stsClientB)) {
      providerB.resolveCredentials();
    }

    verify(stsClientA, times(1)).assumeRole(any(AssumeRoleRequest.class));
    verify(stsClientB, times(1)).assumeRole(any(AssumeRoleRequest.class));
  }

  @Test
  public void testCloseClosesStsClient() {
    StsClient stsClient = mockStsClient();
    new HoodieConfigAWSAssumedRoleCredentialsProvider(props("ext-1", "session-1"), stsClient).close();
    verify(stsClient).close();
  }

  @Test
  public void testClosingAwsClientClosesStsClient() {
    StsClient stsClient = mockStsClient();
    AwsCredentialsProviderChain chain = AwsCredentialsProviderChain.builder()
        .credentialsProviders(new HoodieConfigAWSAssumedRoleCredentialsProvider(props("ext-1", "session-1"), stsClient))
        .build();
    DynamoDbClient dynamoDbClient = DynamoDbClient.builder()
        .region(Region.US_EAST_1)
        .credentialsProvider(chain)
        .build();

    dynamoDbClient.close();

    verify(stsClient, atLeastOnce()).close();
  }

  private static StsClient mockStsClient() {
    StsClient stsClient = mock(StsClient.class);
    when(stsClient.assumeRole(any(AssumeRoleRequest.class))).thenReturn(AssumeRoleResponse.builder()
        .credentials(Credentials.builder()
            .accessKeyId("access-key")
            .secretAccessKey("secret-key")
            .sessionToken("session-token")
            .expiration(Instant.now().plus(1, ChronoUnit.HOURS))
            .build())
        .build());
    return stsClient;
  }

  private static Properties props(String externalId, String sessionName) {
    Properties props = new Properties();
    props.setProperty(HoodieAWSConfig.AWS_ASSUME_ROLE_ARN.key(), ROLE_ARN);
    if (externalId != null) {
      props.setProperty(HoodieAWSConfig.AWS_ASSUME_ROLE_EXTERNAL_ID.key(), externalId);
    }
    if (sessionName != null) {
      props.setProperty(HoodieAWSConfig.AWS_ASSUME_ROLE_SESSION_NAME.key(), sessionName);
    }
    return props;
  }
}

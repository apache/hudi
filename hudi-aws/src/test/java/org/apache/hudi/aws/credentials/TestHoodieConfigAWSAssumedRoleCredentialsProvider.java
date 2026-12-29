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

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.services.sts.auth.StsAssumeRoleCredentialsProvider;

import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;

public class TestHoodieConfigAWSAssumedRoleCredentialsProvider {

  private static final String ROLE_ARN = "arn:aws:iam::123456789012:role/test-assumed-role-cache";

  @BeforeAll
  public static void setUp() {
    System.setProperty("aws.region", "eu-west-1");
  }

  @AfterAll
  public static void tearDown() {
    System.clearProperty("aws.region");
  }

  @Test
  public void testProviderSharedForSameRole() {
    Properties props = props(ROLE_ARN + "-shared", "ext-1", "session-1");
    HoodieConfigAWSAssumedRoleCredentialsProvider first = new HoodieConfigAWSAssumedRoleCredentialsProvider(props);
    HoodieConfigAWSAssumedRoleCredentialsProvider second = new HoodieConfigAWSAssumedRoleCredentialsProvider(props);
    assertSame(first.getCredentialsProvider(), second.getCredentialsProvider());
  }

  @Test
  public void testProviderNotSharedAcrossRoleExternalIdOrSession() {
    StsAssumeRoleCredentialsProvider base = provider(ROLE_ARN + "-cached", "ext-1", "session-1");
    assertNotSame(base, provider(ROLE_ARN + "-cached", "ext-2", "session-1"));
    assertNotSame(base, provider(ROLE_ARN + "-cached", "ext-1", "session-2"));
    assertNotSame(base, provider(ROLE_ARN + "-other", "ext-1", "session-1"));
    assertNotSame(base, provider(ROLE_ARN + "-cached", null, "session-1"));
  }

  @Test
  public void testBlankExternalIdAndSessionNameTreatedAsUnset() {
    assertSame(provider(ROLE_ARN + "-blank", "", "session-1"), provider(ROLE_ARN + "-blank", null, "session-1"));

    Properties noSessionName = new Properties();
    noSessionName.setProperty(HoodieAWSConfig.AWS_ASSUME_ROLE_ARN.key(), ROLE_ARN + "-blank");
    StsAssumeRoleCredentialsProvider unset = new HoodieConfigAWSAssumedRoleCredentialsProvider(noSessionName).getCredentialsProvider();
    assertSame(unset, provider(ROLE_ARN + "-blank", null, ""));
    assertSame(unset, provider(ROLE_ARN + "-blank", null, "hoodie"));
  }

  private static StsAssumeRoleCredentialsProvider provider(String roleArn, String externalId, String sessionName) {
    return new HoodieConfigAWSAssumedRoleCredentialsProvider(props(roleArn, externalId, sessionName)).getCredentialsProvider();
  }

  private static Properties props(String roleArn, String externalId, String sessionName) {
    Properties props = new Properties();
    props.setProperty(HoodieAWSConfig.AWS_ASSUME_ROLE_ARN.key(), roleArn);
    if (externalId != null) {
      props.setProperty(HoodieAWSConfig.AWS_ASSUME_ROLE_EXTERNAL_ID.key(), externalId);
    }
    props.setProperty(HoodieAWSConfig.AWS_ASSUME_ROLE_SESSION_NAME.key(), sessionName);
    return props;
  }
}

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

import org.apache.hudi.common.util.StringUtils;
import org.apache.hudi.common.util.VisibleForTesting;
import org.apache.hudi.config.HoodieAWSConfig;

import lombok.extern.slf4j.Slf4j;
import software.amazon.awssdk.auth.credentials.AwsCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.services.sts.StsClient;
import software.amazon.awssdk.services.sts.auth.StsAssumeRoleCredentialsProvider;
import software.amazon.awssdk.services.sts.model.AssumeRoleRequest;

import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Credentials provider which assumes AWS role from Hoodie config and fetches its credentials.
 */
@Slf4j
public class HoodieConfigAWSAssumedRoleCredentialsProvider implements AwsCredentialsProvider {

  /**
   * Providers cached by roleArn|externalId|sessionName. Lock providers are rebuilt on every commit, so building
   * a fresh StsClient each time would leak one client and its connection pool per commit. This wrapper is not
   * SdkAutoCloseable, so closing the owning DynamoDB/S3 client never reaches the shared provider; providers live
   * for the JVM lifetime and are intentionally never closed. The STS client region comes from the default region
   * chain, as before.
   */
  private static final Map<String, StsAssumeRoleCredentialsProvider> ASSUME_ROLE_PROVIDERS = new ConcurrentHashMap<>();

  private final StsAssumeRoleCredentialsProvider credentialsProvider;

  public HoodieConfigAWSAssumedRoleCredentialsProvider(Properties props) {
    final String roleArn = props.getProperty(HoodieAWSConfig.AWS_ASSUME_ROLE_ARN.key());
    final String rawExternalId = props.getProperty(HoodieAWSConfig.AWS_ASSUME_ROLE_EXTERNAL_ID.key());
    final String rawSessionName = props.getProperty(HoodieAWSConfig.AWS_ASSUME_ROLE_SESSION_NAME.key());
    final String externalId = StringUtils.isNullOrEmpty(rawExternalId) ? null : rawExternalId;
    final String sessionName = StringUtils.isNullOrEmpty(rawSessionName)
          ? HoodieAWSConfig.AWS_ASSUME_ROLE_SESSION_NAME.defaultValue() : rawSessionName;
    String cacheKey = String.join("|", roleArn, externalId == null ? "" : externalId, sessionName);

    this.credentialsProvider = ASSUME_ROLE_PROVIDERS.computeIfAbsent(cacheKey,
          ignored -> StsAssumeRoleCredentialsProvider.builder()
                .stsClient(StsClient.builder().build())
                .refreshRequest(AssumeRoleRequest.builder()
                      .roleArn(roleArn)
                      .roleSessionName(sessionName)
                      .externalId(externalId)
                      .build())
                .build());
  }

  @VisibleForTesting
  StsAssumeRoleCredentialsProvider getCredentialsProvider() {
    return credentialsProvider;
  }

  public static boolean validConf(Properties props) {
    String roleArn = props.getProperty(HoodieAWSConfig.AWS_ASSUME_ROLE_ARN.key());
    return !StringUtils.isNullOrEmpty(roleArn);
  }

  @Override
  public AwsCredentials resolveCredentials() {
    return credentialsProvider.resolveCredentials();
  }
}

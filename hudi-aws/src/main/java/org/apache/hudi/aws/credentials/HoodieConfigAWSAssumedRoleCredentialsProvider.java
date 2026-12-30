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

import org.apache.hudi.common.util.CloseableUtils;
import org.apache.hudi.common.util.StringUtils;
import org.apache.hudi.common.util.VisibleForTesting;
import org.apache.hudi.config.HoodieAWSConfig;

import lombok.extern.slf4j.Slf4j;
import software.amazon.awssdk.auth.credentials.AwsCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.services.sts.StsClient;
import software.amazon.awssdk.services.sts.auth.StsAssumeRoleCredentialsProvider;
import software.amazon.awssdk.services.sts.model.AssumeRoleRequest;
import software.amazon.awssdk.utils.IoUtils;
import software.amazon.awssdk.utils.SdkAutoCloseable;

import java.util.Properties;

/**
 * Credentials provider which assumes AWS role from Hoodie config and fetches its credentials.
 * It owns its {@link StsClient}, which is closed together with the provider, for example when
 * the AWS client holding the credentials provider chain is closed.
 */
@Slf4j
public class HoodieConfigAWSAssumedRoleCredentialsProvider implements AwsCredentialsProvider, SdkAutoCloseable {

  private final StsClient stsClient;
  private final StsAssumeRoleCredentialsProvider credentialsProvider;

  public HoodieConfigAWSAssumedRoleCredentialsProvider(Properties props) {
    this(props, StsClient.builder().build());
  }

  @VisibleForTesting
  HoodieConfigAWSAssumedRoleCredentialsProvider(Properties props, StsClient stsClient) {
    this.stsClient = stsClient;
    try {
      this.credentialsProvider = StsAssumeRoleCredentialsProvider.builder()
            .stsClient(stsClient)
            .refreshRequest(buildAssumeRoleRequest(props))
            .build();
    } catch (Throwable e) {
      CloseableUtils.closeSuppressing(stsClient, e);
      throw e;
    }
  }

  @VisibleForTesting
  static AssumeRoleRequest buildAssumeRoleRequest(Properties props) {
    String externalId = props.getProperty(HoodieAWSConfig.AWS_ASSUME_ROLE_EXTERNAL_ID.key());
    String sessionName = props.getProperty(HoodieAWSConfig.AWS_ASSUME_ROLE_SESSION_NAME.key());
    return AssumeRoleRequest.builder()
          .roleArn(props.getProperty(HoodieAWSConfig.AWS_ASSUME_ROLE_ARN.key()))
          .roleSessionName(isBlank(sessionName) ? HoodieAWSConfig.AWS_ASSUME_ROLE_SESSION_NAME.defaultValue() : sessionName)
          .externalId(isBlank(externalId) ? null : externalId)
          .build();
  }

  public static boolean validConf(Properties props) {
    String roleArn = props.getProperty(HoodieAWSConfig.AWS_ASSUME_ROLE_ARN.key());
    return !StringUtils.isNullOrEmpty(roleArn);
  }

  @Override
  public AwsCredentials resolveCredentials() {
    return credentialsProvider.resolveCredentials();
  }

  @Override
  public void close() {
    IoUtils.closeQuietly(credentialsProvider, log);
    IoUtils.closeQuietly(stsClient, log);
  }

  private static boolean isBlank(String value) {
    return value == null || value.trim().isEmpty();
  }
}

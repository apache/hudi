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

package org.apache.hudi.exception;

import org.apache.hudi.storage.StoragePath;

import java.io.IOException;

/**
 * <p>
 * Exception thrown when a properties file (e.g. hoodie.properties) and its backup are both absent from a meta folder
 * that exists. A failure to read files that are present is reported as a plain {@link HoodieIOException} instead.
 * </p>
 */
public class HoodiePropertiesNotFoundException extends HoodieIOException {

  private final StoragePath propertiesPath;

  public HoodiePropertiesNotFoundException(StoragePath propertiesPath, IOException cause) {
    super("Could not load Hoodie properties from " + propertiesPath, cause);
    this.propertiesPath = propertiesPath;
  }

  public StoragePath getPropertiesPath() {
    return propertiesPath;
  }
}

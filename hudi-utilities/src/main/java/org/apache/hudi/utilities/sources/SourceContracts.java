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

package org.apache.hudi.utilities.sources;

import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.util.StringUtils;
import org.apache.hudi.exception.HoodieException;

import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;

/** The source contracts the streamer applies, by source class: a source declares its contract with {@link WithSourceContract}. */
public final class SourceContracts {

  /** The contract of a source that declares none: the job's properties are used as given. */
  public static final SourceContract NONE = props -> props;

  private SourceContracts() {
  }

  /**
   * The contract a source class declares ({@link WithSourceContract}, inherited by subclasses), built with the job's properties;
   * {@link #NONE} for a source that declares none. Reads the class without initializing it; normal source loading reports an
   * unknown class, which gets {@link #NONE} here.
   *
   * @throws HoodieException when the declared contract class has no public constructor taking {@link TypedProperties}
   */
  public static SourceContract of(String sourceClassName, TypedProperties props) {
    if (StringUtils.isNullOrEmpty(sourceClassName)) {
      return NONE;
    }
    Class<?> sourceClass;
    try {
      sourceClass = Class.forName(sourceClassName.trim(), false, SourceContracts.class.getClassLoader());
    } catch (ClassNotFoundException | LinkageError e) {
      return NONE;
    }
    WithSourceContract declared = sourceClass.getAnnotation(WithSourceContract.class);
    return declared == null ? NONE : newContract(sourceClass, declared.value(), props);
  }

  /** Builds {@code contractClass} with the job's properties; a failure of its constructor propagates as thrown. */
  private static SourceContract newContract(Class<?> sourceClass, Class<? extends SourceContract> contractClass, TypedProperties props) {
    Constructor<? extends SourceContract> constructor;
    try {
      constructor = contractClass.getConstructor(TypedProperties.class);
    } catch (NoSuchMethodException e) {
      throw new HoodieException("Source " + sourceClass.getName() + " declares the contract " + contractClass.getName()
          + ", which needs a public constructor taking " + TypedProperties.class.getName(), e);
    }
    try {
      return constructor.newInstance(props);
    } catch (InvocationTargetException e) {
      if (e.getCause() instanceof RuntimeException) {
        throw (RuntimeException) e.getCause();
      }
      if (e.getCause() instanceof Error) {
        throw (Error) e.getCause();
      }
      throw new HoodieException("Cannot build the contract " + contractClass.getName() + " of source " + sourceClass.getName(), e.getCause());
    } catch (InstantiationException | IllegalAccessException e) {
      throw new HoodieException("Cannot build the contract " + contractClass.getName() + " of source " + sourceClass.getName(), e);
    }
  }
}

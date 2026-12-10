/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.spark

/** Access to the shuffle files of the local block manager, which is private to Spark. */
object HoodieShuffleFilesUtils {

  /** The number of reducers of each shuffle the local block manager holds an index file of, by shuffle id. */
  def reducersByShuffle(): Map[Int, Int] =
    SparkEnv.get.blockManager.diskBlockManager.getAllFiles()
      .filter(file => file.getName.startsWith("shuffle_") && file.getName.endsWith(".index"))
      // An index file holds the offsets of the reducer blocks: a long per reducer and one more.
      .map(file => file.getName.split("_")(1).toInt -> (file.length() / 8 - 1).toInt)
      .toMap
}

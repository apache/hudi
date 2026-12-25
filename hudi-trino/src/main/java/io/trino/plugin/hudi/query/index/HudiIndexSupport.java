/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.trino.plugin.hudi.query.index;

import io.trino.spi.predicate.TupleDomain;
import org.apache.hudi.common.model.FileSlice;

import java.util.concurrent.CompletableFuture;

public interface HudiIndexSupport
{
    boolean canApply(TupleDomain<String> tupleDomain);

    /**
     * Starts the background lookup that {@link #shouldSkipFileSlice} relies on, if the index has one. Called only
     * for the index selected for the query, so that an index that is not used never reads the table metadata.
     *
     * @return a future that is done once the lookup no longer reads the table metadata. This can be long after
     * {@link #shouldSkipFileSlice} stopped waiting for it.
     */
    default CompletableFuture<?> startLookup()
    {
        return CompletableFuture.completedFuture(null);
    }

    default boolean shouldSkipFileSlice(FileSlice slice)
    {
        return false;
    }
}

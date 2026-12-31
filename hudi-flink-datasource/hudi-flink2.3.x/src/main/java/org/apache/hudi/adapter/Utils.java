/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hudi.adapter;

import org.apache.hudi.common.schema.internal.InternalSchema;
import org.apache.hudi.common.schema.internal.Type;
import org.apache.hudi.common.schema.internal.action.InternalSchemaChangeApplier;
import org.apache.hudi.common.util.VisibleForTesting;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.exception.HoodieNotSupportedException;

import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.core.memory.ManagedMemoryUseCase;
import org.apache.flink.runtime.execution.Environment;
import org.apache.flink.runtime.io.disk.iomanager.IOManager;
import org.apache.flink.runtime.memory.MemoryManager;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.table.api.config.ExecutionConfigOptions;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.ObjectIdentifier;
import org.apache.flink.table.catalog.ResolvedCatalogTable;
import org.apache.flink.table.catalog.TableChange;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.factories.FactoryUtil;
import org.apache.flink.table.runtime.generated.NormalizedKeyComputer;
import org.apache.flink.table.runtime.generated.RecordComparator;
import org.apache.flink.table.runtime.operators.sort.BinaryExternalSorter;
import org.apache.flink.table.runtime.typeutils.AbstractRowDataSerializer;
import org.apache.flink.table.runtime.typeutils.BinaryRowDataSerializer;
import org.apache.flink.table.types.logical.LogicalType;

import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import java.util.function.Supplier;

import static org.apache.hudi.common.schema.internal.action.TableChange.ColumnPositionChange.ColumnPositionType.AFTER;
import static org.apache.hudi.common.schema.internal.action.TableChange.ColumnPositionChange.ColumnPositionType.FIRST;
import static org.apache.hudi.common.schema.internal.action.TableChange.ColumnPositionChange.ColumnPositionType.NO_OPERATION;

/**
 * Adapter utils.
 */
public class Utils {
  public static final ConfigOption<Boolean> ENABLE_UNALIGNED = CheckpointingOptions.ENABLE_UNALIGNED;

  /**
   * Position of the comparator among the constructor parameters of {@code BinaryExternalSorter}.
   */
  private static final int SORTER_COMPARATOR_INDEX = 7;

  /**
   * The constructor of every sorter class that was asked for, so that it is looked up once per class.
   */
  private static final Map<Class<?>, SorterConstructor> SORTER_CONSTRUCTORS = new ConcurrentHashMap<>();

  public static FactoryUtil.DefaultDynamicTableContext getTableContext(
      ObjectIdentifier tablePath,
      ResolvedCatalogTable catalogTable,
      ReadableConfig conf) {
    return new FactoryUtil.DefaultDynamicTableContext(tablePath, catalogTable,
        Collections.emptyMap(), conf, Thread.currentThread().getContextClassLoader(), false);
  }

  /**
   * Creates a {@link BinaryExternalSorter}.
   *
   * <p>The sorter constructor takes a {@code RecordComparator} in Flink 2.3.0 and a
   * {@code Supplier<RecordComparator>} since Flink 2.3.1 (FLINK-40959). The constructor is looked up
   * by reflection, once, so that the same jar works with both.
   *
   * <p>{@code comparatorFactory} has to return a new comparator on every call. A generated comparator
   * can keep the state of a call in instance fields, so the sort thread and the merge thread of the
   * sorter must not share one. Flink 2.3.1 asks the factory for a comparator for each of them. Flink
   * 2.3.0 uses the one comparator it is given on both threads, so it gets one that forwards to an
   * instance per thread.
   */
  public static BinaryExternalSorter getBinaryExternalSorter(
      final Object owner,
      MemoryManager memoryManager,
      long reservedMemorySize,
      IOManager ioManager,
      AbstractRowDataSerializer<RowData> inputSerializer,
      BinaryRowDataSerializer serializer,
      NormalizedKeyComputer normalizedKeyComputer,
      Supplier<RecordComparator> comparatorFactory,
      Configuration conf) {
    return newSorter(BinaryExternalSorter.class, owner, memoryManager, reservedMemorySize,
        ioManager, inputSerializer, serializer, normalizedKeyComputer, comparatorFactory,
        conf.get(ExecutionConfigOptions.TABLE_EXEC_SORT_MAX_NUM_FILE_HANDLES),
        conf.get(ExecutionConfigOptions.TABLE_EXEC_SPILL_COMPRESSION_ENABLED),
        (int) conf.get(
             ExecutionConfigOptions.TABLE_EXEC_SPILL_COMPRESSION_BLOCK_SIZE).getBytes(),
        conf.get(ExecutionConfigOptions.TABLE_EXEC_SORT_ASYNC_MERGE_ENABLED));
  }

  /**
   * Instantiates {@code sorterClass} through the constructor form it has. The form with a
   * {@code Supplier<RecordComparator>} gets {@code comparatorFactory} itself, the form with a
   * {@code RecordComparator} gets a comparator that forwards to an instance per thread. An exception
   * of the constructor is rethrown as it is.
   */
  @VisibleForTesting
  static <T> T newSorter(
      Class<T> sorterClass,
      Object owner,
      MemoryManager memoryManager,
      long reservedMemorySize,
      IOManager ioManager,
      AbstractRowDataSerializer<RowData> inputSerializer,
      BinaryRowDataSerializer serializer,
      NormalizedKeyComputer normalizedKeyComputer,
      Supplier<RecordComparator> comparatorFactory,
      int maxNumFileHandles,
      boolean compressionEnabled,
      int compressionBlockSize,
      boolean asyncMergeEnabled) {
    SorterConstructor sorterConstructor = sorterConstructor(sorterClass);
    Object comparatorArgument = sorterConstructor.takesComparatorFactory
        ? comparatorFactory : new PerThreadComparator(comparatorFactory);
    try {
      return sorterClass.cast(sorterConstructor.constructor.newInstance(owner, memoryManager,
          reservedMemorySize, ioManager, inputSerializer, serializer, normalizedKeyComputer,
          comparatorArgument, maxNumFileHandles, compressionEnabled, compressionBlockSize, asyncMergeEnabled));
    } catch (InvocationTargetException e) {
      Throwable cause = e.getCause();
      if (cause instanceof RuntimeException) {
        throw (RuntimeException) cause;
      }
      if (cause instanceof Error) {
        throw (Error) cause;
      }
      throw new HoodieException("Failed to create " + sorterClass.getName(), cause);
    } catch (ReflectiveOperationException e) {
      throw new HoodieException("Failed to create " + sorterClass.getName(), e);
    }
  }

  /**
   * Returns the constructor of {@code sorterClass} and its form. Only the first call for a class
   * looks them up.
   */
  @VisibleForTesting
  static SorterConstructor sorterConstructor(Class<?> sorterClass) {
    return SORTER_CONSTRUCTORS.computeIfAbsent(sorterClass, Utils::findSorterConstructor);
  }

  private static SorterConstructor findSorterConstructor(Class<?> sorterClass) {
    Class<?>[] parameterTypes = {Object.class, MemoryManager.class, long.class, IOManager.class,
        AbstractRowDataSerializer.class, BinaryRowDataSerializer.class, NormalizedKeyComputer.class,
        Supplier.class, int.class, boolean.class, int.class, boolean.class};
    try {
      return new SorterConstructor(sorterClass.getConstructor(parameterTypes), true);
    } catch (NoSuchMethodException noSupplierForm) {
      parameterTypes[SORTER_COMPARATOR_INDEX] = RecordComparator.class;
      try {
        return new SorterConstructor(sorterClass.getConstructor(parameterTypes), false);
      } catch (NoSuchMethodException e) {
        throw new HoodieNotSupportedException(sorterClass.getName() + " has no constructor that takes a"
            + " RecordComparator or a Supplier<RecordComparator>, this Flink version is not supported.");
      }
    }
  }

  /**
   * A sorter constructor and the form of its comparator parameter: a
   * {@code Supplier<RecordComparator>} (Flink 2.3.1) or a {@code RecordComparator} (Flink 2.3.0).
   */
  @VisibleForTesting
  static final class SorterConstructor {
    private final Constructor<?> constructor;
    private final boolean takesComparatorFactory;

    private SorterConstructor(Constructor<?> constructor, boolean takesComparatorFactory) {
      this.constructor = constructor;
      this.takesComparatorFactory = takesComparatorFactory;
    }
  }

  /**
   * Forwards every call to a comparator that belongs to the calling thread. The factory creates it
   * on the first call of that thread. The comparators are kept here and not in a {@code ThreadLocal},
   * so that nothing stays behind on a thread that lives longer than the sorter.
   */
  private static final class PerThreadComparator implements RecordComparator {
    private final Supplier<RecordComparator> comparatorFactory;
    private final Map<Thread, RecordComparator> comparators = new ConcurrentHashMap<>();

    private PerThreadComparator(Supplier<RecordComparator> comparatorFactory) {
      this.comparatorFactory = comparatorFactory;
    }

    @Override
    public int compare(RowData row1, RowData row2) {
      Thread thread = Thread.currentThread();
      RecordComparator comparator = comparators.get(thread);
      if (comparator == null) {
        comparator = comparators.computeIfAbsent(thread, key -> comparatorFactory.get());
      }
      return comparator.compare(row1, row2);
    }
  }

  public static InternalSchema applyTableChange(InternalSchema oldSchema, List changes, Function<LogicalType, Type> convertFunc) {
    InternalSchema newSchema = oldSchema;
    for (Object change : changes) {
      TableChange tableChange = (TableChange) change;
      newSchema = applyTableChange(newSchema, tableChange, convertFunc);
    }
    return newSchema;
  }

  /**
   * Computes the managed memory size available for the given stream operator.
   * <p>
   * This method retrieves the memory manager from the operator's execution environment
   * and calculates the memory size allocated for the operator based on the configured
   * managed memory fraction and the task manager's memory settings.
   *
   * @param operator the stream operator for which to compute managed memory
   * @return the computed managed memory size in bytes
   */
  public static long computeManagedMemory(AbstractStreamOperator<?> operator) {
    final Environment environment = operator.getContainingTask().getEnvironment();
    return environment
        .getMemoryManager()
        .computeMemorySize(
            operator.getOperatorConfig()
                .getManagedMemoryFractionOperatorUseCaseOfSlot(
                    ManagedMemoryUseCase.OPERATOR,
                    environment.getJobConfiguration(),
                    environment.getTaskManagerInfo().getConfiguration(),
                    environment.getUserCodeClassLoader().asClassLoader()));
  }

  private static InternalSchema applyTableChange(InternalSchema oldSchema, TableChange change, Function<LogicalType, Type> convertFunc) {
    InternalSchemaChangeApplier changeApplier = new InternalSchemaChangeApplier(oldSchema);
    if (change instanceof TableChange.AddColumn) {
      if (((TableChange.AddColumn) change).getColumn().isPhysical()) {
        TableChange.AddColumn add = (TableChange.AddColumn) change;
        Column column = add.getColumn();
        String colName = column.getName();
        Type colType = convertFunc.apply(column.getDataType().getLogicalType());
        String comment = column.getComment().orElse(null);
        Pair<org.apache.hudi.common.schema.internal.action.TableChange.ColumnPositionChange.ColumnPositionType, String> colPositionPair =
            parseColumnPosition(add.getPosition());
        return changeApplier.applyAddChange(
            colName, colType, comment, colPositionPair.getRight(), colPositionPair.getLeft());
      } else {
        throw new HoodieNotSupportedException("Add non-physical column is not supported yet.");
      }
    } else if (change instanceof TableChange.DropColumn) {
      TableChange.DropColumn drop = (TableChange.DropColumn) change;
      return changeApplier.applyDeleteChange(drop.getColumnName());
    } else if (change instanceof TableChange.ModifyColumnName) {
      TableChange.ModifyColumnName modify = (TableChange.ModifyColumnName) change;
      String oldColName = modify.getOldColumnName();
      String newColName = modify.getNewColumnName();
      return changeApplier.applyRenameChange(oldColName, newColName);
    } else if (change instanceof TableChange.ModifyPhysicalColumnType) {
      TableChange.ModifyPhysicalColumnType modify = (TableChange.ModifyPhysicalColumnType) change;
      String colName = modify.getOldColumn().getName();
      Type newColType = convertFunc.apply(modify.getNewType().getLogicalType());
      return changeApplier.applyColumnTypeChange(colName, newColType);
    } else if (change instanceof TableChange.ModifyColumnPosition) {
      TableChange.ModifyColumnPosition modify = (TableChange.ModifyColumnPosition) change;
      String colName = modify.getOldColumn().getName();
      Pair<org.apache.hudi.common.schema.internal.action.TableChange.ColumnPositionChange.ColumnPositionType, String> colPositionPair =
          parseColumnPosition(modify.getNewPosition());
      return changeApplier.applyReOrderColPositionChange(
          colName, colPositionPair.getRight(), colPositionPair.getLeft());
    } else if (change instanceof TableChange.ModifyColumnComment) {
      TableChange.ModifyColumnComment modify  = (TableChange.ModifyColumnComment) change;
      String colName = modify.getOldColumn().getName();
      String comment = modify.getNewComment();
      return changeApplier.applyColumnCommentChange(colName, comment);
    } else if (change instanceof TableChange.ResetOption || change instanceof TableChange.SetOption) {
      return oldSchema;
    } else {
      throw new HoodieNotSupportedException(change.getClass().getSimpleName() + " is not supported.");
    }
  }

  private static Pair<org.apache.hudi.common.schema.internal.action.TableChange.ColumnPositionChange.ColumnPositionType, String> parseColumnPosition(TableChange.ColumnPosition colPosition) {
    org.apache.hudi.common.schema.internal.action.TableChange.ColumnPositionChange.ColumnPositionType positionType;
    String position = "";
    if (colPosition instanceof TableChange.First) {
      positionType = FIRST;
    } else if (colPosition instanceof TableChange.After) {
      positionType = AFTER;
      position = ((TableChange.After) colPosition).column();
    } else {
      positionType = NO_OPERATION;
    }
    return Pair.of(positionType, position);
  }
}

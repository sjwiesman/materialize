// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file at the root of this repository.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

package com.materialize.flink;

import java.lang.reflect.Proxy;
import java.util.*;
import java.util.function.BiFunction;
import org.apache.flink.api.common.*;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.accumulators.AccumulatorRegistry;
import org.apache.flink.runtime.checkpoint.*;
import org.apache.flink.runtime.checkpoint.channel.ChannelStateWriteRequestExecutorFactory;
import org.apache.flink.runtime.execution.Environment;
import org.apache.flink.runtime.executiongraph.ExecutionAttemptID;
import org.apache.flink.runtime.externalresource.ExternalResourceInfoProvider;
import org.apache.flink.runtime.io.network.api.writer.ResultPartitionWriter;
import org.apache.flink.runtime.io.network.partition.consumer.IndexedInputGate;
import org.apache.flink.runtime.jobgraph.*;
import org.apache.flink.runtime.metrics.groups.UnregisteredMetricGroups;
import org.apache.flink.runtime.query.KvStateRegistry;
import org.apache.flink.runtime.state.*;
import org.apache.flink.runtime.taskmanager.TaskManagerRuntimeInfo;
import org.apache.flink.streaming.api.graph.*;
import org.apache.flink.streaming.api.operators.*;
import org.apache.flink.streaming.runtime.operators.TimestampsAndWatermarksOperatorFactory;
import org.apache.flink.streaming.runtime.tasks.*;
import org.apache.flink.streaming.runtime.tasks.mailbox.MailboxExecutorFactory;
import org.apache.flink.util.SimpleUserCodeClassLoader;

final class LocalTask extends StreamTask<Object, StreamOperator<Object>> {
  final StepClock clock;
  final StepClock generatorClock;
  final AsyncIo.Mailbox async;

  LocalTask(
      Plan plan,
      StepClock clock,
      Optional<Long> checkpoint,
      StreamNode node,
      int index,
      AsyncIo.Mailbox async)
      throws Exception {
    super(environment(plan, checkpoint, node, index, async), clock);
    this.async = async;
    this.clock = clock;
    // Check for inactivity after this step's records, without delaying other processing timers.
    generatorClock =
        plan.idleOutputs.contains(node.getId())
                && node.getOperatorFactory() instanceof TimestampsAndWatermarksOperatorFactory<?>
            ? new StepClock(clock.absoluteTimeMillis())
            : clock;
  }

  protected void init() {}

  @Override
  public MailboxExecutorFactory getMailboxExecutorFactory() {
    var factory = super.getMailboxExecutorFactory();
    return async == null ? factory : index -> async.bind(factory.createExecutor(index));
  }

  @Override
  public ProcessingTimeServiceFactory getProcessingTimeServiceFactory() {
    return executor -> async == null ? generatorClock : async;
  }

  void drain() throws Exception {
    if (async != null) return;
    while (hasMail()) runMailboxStep();
  }

  private static <T> T service(Class<T> type, BiFunction<String, Object[], Object> call) {
    return type.cast(
        Proxy.newProxyInstance(
            type.getClassLoader(),
            new Class<?>[] {type},
            (proxy, method, args) -> call.apply(method.getName(), args)));
  }

  private static Environment environment(
      Plan plan, Optional<Long> checkpoint, StreamNode node, int index, AsyncIo.Mailbox async) {
    var graph = plan.graph;
    var job = plan.job;
    var execution = ExecutionAttemptID.randomId();
    var metrics = UnregisteredMetricGroups.createUnregisteredTaskMetricGroup();
    var accumulators = new AccumulatorRegistry(job, execution);
    var registry = new KvStateRegistry().createTaskRegistry(job, execution.getJobVertexId());
    var config = new StreamConfig(new Configuration());
    config.setVertexNonChainedOutputs(List.of());
    config.setOperatorID(new OperatorID());
    config.setOperatorName("worker");
    config.serializeAllConfigs();
    var manager =
        service(
            TaskManagerRuntimeInfo.class,
            (name, args) ->
                switch (name) {
                  case "getConfiguration" -> new Configuration();
                  case "getTmpDirectories" -> new String[] {System.getProperty("java.io.tmpdir")};
                  case "shouldExitJvmOnOutOfMemoryError" -> false;
                  default -> throw new UnsupportedOperationException(name);
                });
    var state =
        service(
            TaskStateManager.class,
            (name, args) ->
                switch (name) {
                  case "prioritizedOperatorState" ->
                      checkpoint
                          .map(PrioritizedOperatorSubtaskState::empty)
                          .orElseGet(PrioritizedOperatorSubtaskState::emptyNotRestored);
                  case "getRestoreCheckpointId" -> checkpoint;
                  case "getSubtaskJobManagerRestoredState" -> Optional.empty();
                  case "createLocalRecoveryConfig" ->
                      LocalRecoveryConfig.BACKUP_AND_RECOVERY_DISABLED;
                  case "isTaskDeployedAsFinished" -> false;
                  case "getFileMergingSnapshotManager", "getStateChangelogStorage", "close" -> null;
                  default -> throw new UnsupportedOperationException(name);
                });
    var services = new HashMap<String, Object>();
    return service(
        Environment.class,
        (name, args) -> {
          if (name.startsWith("set")) {
            services.put("get" + name.substring(3), args[0]);
            return null;
          }
          if (services.containsKey(name)) return services.get(name);
          return switch (name) {
            case "getTaskManagerInfo" -> manager;
            case "getTaskConfiguration" -> config.getConfiguration();
            case "getJobConfiguration" -> graph.getJobConfiguration();
            case "getExecutionConfig" -> graph.getExecutionConfig();
            case "getJobID" -> job;
            case "getJobType" -> JobType.STREAMING;
            case "getJobVertexId" -> execution.getJobVertexId();
            case "getExecutionId" -> execution;
            case "getJobInfo" -> new JobInfoImpl(job, graph.getJobName());
            case "getTaskInfo" ->
                new TaskInfoImpl(
                    node.getOperatorName(), Plan.max(node), index, node.getParallelism(), 0);
            case "getMetricGroup" -> metrics;
            case "getTaskStateManager" -> state;
            case "getTaskKvStateRegistry" -> registry;
            case "getExternalResourceInfoProvider" ->
                ExternalResourceInfoProvider.NO_EXTERNAL_RESOURCES;
            case "getAccumulatorRegistry" -> accumulators;
            case "getDistributedCacheEntries" -> Map.of();
            case "getAllInputGates" -> new IndexedInputGate[0];
            case "getAllWriters" -> new ResultPartitionWriter[0];
            case "getChannelStateExecutorFactory" ->
                new ChannelStateWriteRequestExecutorFactory(job);
            case "getUserCodeClassLoader" ->
                SimpleUserCodeClassLoader.create(Thread.currentThread().getContextClassLoader());
            case "failExternally" -> {
              if (async == null)
                throw new IllegalStateException("Operator failed", (Throwable) args[0]);
              async.fail((Throwable) args[0]);
              yield null;
            }
            default -> throw new UnsupportedOperationException(name);
          };
        });
  }

  StreamTaskStateInitializer initializer(RowBackend backend) {
    return new StreamTaskStateInitializerImpl(
        getEnvironment(),
        backend,
        new SubTaskInitializationMetricsBuilder(clock.absoluteTimeMillis()),
        clock::absoluteTimeMillis,
        InternalTimeServiceManagerImpl::create,
        StreamTaskCancellationContext.alwaysRunning());
  }
}

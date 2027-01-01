// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file at the root of this repository.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

package com.materialize.flink;

import java.nio.ByteBuffer;
import java.util.*;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.api.java.typeutils.runtime.RowSerializer;
import org.apache.flink.cep.operator.CepOperator;
import org.apache.flink.runtime.asyncprocessing.operators.*;
import org.apache.flink.runtime.asyncprocessing.operators.co.*;
import org.apache.flink.runtime.asyncprocessing.operators.windowing.*;
import org.apache.flink.runtime.state.KeyGroupRangeAssignment;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.graph.*;
import org.apache.flink.streaming.api.operators.*;
import org.apache.flink.streaming.api.operators.async.*;
import org.apache.flink.streaming.api.operators.co.*;
import org.apache.flink.streaming.runtime.operators.TimestampsAndWatermarksOperator;
import org.apache.flink.streaming.runtime.operators.sink.SinkWriterOperatorFactory;
import org.apache.flink.streaming.runtime.operators.windowing.*;

final class Plan {
  static final String PROGRAM =
      """
      input state : ((int, List(int)), List(int));
      input entry : ((int, List(int)), (List(int), List(int)));
      input meta : ((List(int), List(int), List(int)), (List(int), List(int)));
      input timer : ((int, List(int)), (List(int), List(int)));
      output flink_state = (state | map((k, v) -> (k, ([0], v)))) + entry + timer;
      output flink_timer = timer | map(((i, _), (s, b)) -> ((i, b), s));
      output flink_entry = entry + timer | map(((i, k), (s, v)) -> ((i, k, s), v));
      output flink_meta = meta;
      """;

  @SuppressWarnings("deprecation")
  private static final Set<Class<?>> SUPPORTED =
      Set.of(
          AsyncWaitOperator.class,
          CepOperator.class,
          StreamMap.class,
          StreamFilter.class,
          StreamFlatMap.class,
          StreamProject.class,
          ProcessOperator.class,
          KeyedProcessOperator.class,
          LegacyKeyedProcessOperator.class,
          StreamGroupedReduceOperator.class,
          CoProcessOperator.class,
          KeyedCoProcessOperator.class,
          LegacyKeyedCoProcessOperator.class,
          CoStreamMap.class,
          CoStreamFlatMap.class,
          CoBroadcastWithKeyedOperator.class,
          CoBroadcastWithNonKeyedOperator.class,
          IntervalJoinOperator.class,
          TimestampsAndWatermarksOperator.class,
          WindowOperator.class,
          EvictingWindowOperator.class,
          AsyncStreamFlatMap.class,
          AsyncKeyedProcessOperator.class,
          StreamGroupedReduceAsyncStateOperator.class,
          AsyncKeyedCoProcessOperator.class,
          AsyncKeyedCoProcessOperatorWithWatermarkDelay.class,
          AsyncIntervalJoinOperator.class,
          AsyncWindowOperator.class,
          AsyncEvictingWindowOperator.class);

  final org.apache.flink.api.common.JobID job;
  final StreamGraph graph;
  final List<StreamNode> order;
  final Map<Integer, MzSource> sources = new LinkedHashMap<>();
  final Map<Integer, MzSink> sinks = new LinkedHashMap<>();
  final Map<String, Integer> inputs = new TreeMap<>();
  final Set<String> operators = new HashSet<>();

  final Set<Integer> idleOutputs = new HashSet<>();
  final Set<Integer> valves = new HashSet<>();
  final Set<Integer> async = new HashSet<>();
  int width = 1;
  int frames = 1;

  static int max(StreamNode node) {
    int configured = node.getMaxParallelism();
    return configured > 0
        ? configured
        : KeyGroupRangeAssignment.computeDefaultMaxParallelism(node.getParallelism());
  }

  void restoreMaxima(StateRows state) {
    for (var node : order) {
      String uid = node.getTransformationUID();
      if (uid == null) continue;
      var value = state.get(uid, "max");
      if (value == null) continue;
      int saved = Math.toIntExact(ByteBuffer.wrap(value).getLong());
      KeyGroupRangeAssignment.checkParallelismPreconditions(saved);
      if (node.getMaxParallelism() <= 0) node.setMaxParallelism(saved);
      if (max(node) != saved || node.getParallelism() > saved)
        throw new IllegalStateException("Incompatible maxParallelism for " + uid);
    }
  }

  Plan(StreamGraph graph) {
    this.graph = graph;
    order = graph.getStreamNodesSortedTopologicallyFromSources();
    var jobGraph = graph.getJobGraph();
    job = jobGraph.getJobID();
    for (var vertex : jobGraph.getVertices()) {
      var config = new StreamConfig(vertex.getConfiguration());
      var chain = config.getTransitiveChainedTaskConfigsWithSelf(getClass().getClassLoader());
      for (int id : chain.keySet()) {
        var node = graph.getStreamNode(id);
        node.setParallelism(vertex.getParallelism());
        if (vertex.getMaxParallelism() > 0) node.setMaxParallelism(vertex.getMaxParallelism());
      }
    }
    Set<String> tables =
        new HashSet<>(
            List.of(
                "state",
                "entry",
                "meta",
                "timer",
                "flink_timer",
                "flink_state",
                "flink_meta",
                "flink_entry"));
    for (var n : order) {
      if (n.getParallelism() <= 0 || n.getParallelism() > max(n))
        throw new IllegalArgumentException("Invalid parallelism for " + n);
      KeyGroupRangeAssignment.checkParallelismPreconditions(max(n));
      width = Math.max(width, n.getParallelism());
      var f = n.getOperatorFactory();
      if (f instanceof SourceOperatorFactory<?>) {
        if (!(FlinkInternals.get(f, "source") instanceof MzSource source))
          throw new IllegalArgumentException("Expected MzSource for " + n);
        WatermarkStrategy<?> strategy = FlinkInternals.get(f, "watermarkStrategy");
        if (strategy.getClass() != WatermarkStrategy.noWatermarks().getClass())
          throw new IllegalArgumentException("Assign watermarks downstream of MzSource");
        if (source.name.isBlank()
            || source.name.contains(",")
            || inputs.put(source.name, n.getId()) != null
            || source.name.equals("entry")
            || source.name.equals("state")
            || source.name.equals("timer")
            || source.name.equals("meta"))
          throw new IllegalArgumentException("Invalid or duplicate source " + source.name);
        frames = Math.max(frames, n.getParallelism());
        sources.put(n.getId(), source);
      } else if (f instanceof SinkWriterOperatorFactory<?, ?> writer
          && writer.getSink() instanceof MzSink sink) {
        if (n.getTypeSerializersIn()[0] instanceof RowSerializer row
            && row.getArity() != sink.columns.size())
          throw new IllegalArgumentException("Wrong row arity for sink " + sink.name);
        if (sink.name.isBlank() || sink.name.contains(",") || !tables.add(sink.name))
          throw new IllegalArgumentException("Duplicate or reserved table " + sink.name);
        sinks.put(n.getId(), sink);
      } else {
        Class<?> type = f.getStreamOperatorClass(getClass().getClassLoader());
        if (n.getInEdges().isEmpty() || n.getOutEdges().isEmpty() || !SUPPORTED.contains(type))
          throw new IllegalArgumentException(
              "Unsupported operator " + n + " (" + type.getName() + "). Use MzSource and MzSink");
        String uid = n.getTransformationUID();
        if (n.getInEdges().stream().anyMatch(edge -> idleOutputs.contains(edge.getSourceId())))
          valves.add(n.getId());
        if (type == TimestampsAndWatermarksOperator.class
            ? GeneratorState.withIdleness(FlinkInternals.get(f, "watermarkStrategy"))
            : valves.contains(n.getId())) idleOutputs.add(n.getId());
        Object udf =
            f instanceof UdfStreamOperatorFactory<?> factory ? factory.getUserFunction() : null;
        if (f instanceof AsyncWaitOperatorFactory<?, ?>) {
          async.add(n.getId());
          if ((long) FlinkInternals.get(f, "timeout") <= 0)
            throw new IllegalArgumentException("Set a positive async timeout on " + n);
          udf = FlinkInternals.get(f, "asyncFunction");
        }
        while (udf instanceof org.apache.flink.api.common.functions.WrappingFunction<?> wrapped
            && !(udf instanceof CheckpointListener)) udf = wrapped.getWrappedFunction();
        if (udf instanceof CheckpointListener)
          throw new IllegalArgumentException(
              "External checkpoint listeners are unsupported on " + n);
        if (uid == null
            && (n.getStateKeySerializer() != null
                || n.getInEdges().size() > 1
                || type == TimestampsAndWatermarksOperator.class
                || type == AsyncWaitOperator.class
                || valves.contains(n.getId())
                || type == ProcessOperator.class
                || udf instanceof CheckpointedFunction))
          throw new IllegalArgumentException("Set uid on " + n);
        if (uid != null && (uid.isBlank() || !operators.add(uid)))
          throw new IllegalArgumentException("Invalid or duplicate uid " + uid);
      }
    }
    if (inputs.isEmpty() || sinks.isEmpty())
      throw new IllegalArgumentException("Expected MzSource and MzSink");
  }

  Map<String, Object> manifest(String schema) {
    Map<String, Object> events = new TreeMap<>();
    Map<String, Object> outputs = new TreeMap<>();
    Map<String, Object> columns = new TreeMap<>();
    events.put("entry", "keep");
    events.put("state", "keep");
    events.put("meta", "keep");
    events.put("timer", "keep");
    for (var source : sources.values()) columns.put(source.name, Column.describe(source.columns));
    for (var sink : sinks.values()) {
      events.put(sink.name, "append");
      outputs.put(sink.name, Column.describe(sink.columns));
    }
    return Map.of(
        "program",
        PROGRAM,
        "clock",
        "events",
        "queries",
        List.of("flink_state", "flink_entry", "flink_meta", "flink_timer"),
        "inputs",
        columns,
        "events",
        events,
        "outputs",
        Map.of(schema, outputs));
  }
}

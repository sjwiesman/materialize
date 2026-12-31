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
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.state.StateSnapshotContextSynchronousImpl;
import org.apache.flink.streaming.api.graph.*;
import org.apache.flink.streaming.api.operators.*;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.io.RecordProcessorUtils;
import org.apache.flink.streaming.runtime.operators.TimestampsAndWatermarksOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.util.InstantiationUtil;
import org.apache.flink.util.function.ThrowingConsumer;
import org.apache.flink.util.function.ThrowingRunnable;

@SuppressWarnings({"rawtypes", "unchecked"})
final class Stage implements AutoCloseable {
  private final RowBackend backend;
  private final String uid;
  private final StreamNode node;
  private final StreamOperator operator;
  private final long[] marks;
  private GeneratorState generator;
  private final List<ThrowingRunnable<Exception>> queue = new ArrayList<>();
  private final List<Object> keys = new ArrayList<>();
  private final long[] queuedMarks;
  private final Channels output;

  Stage(StreamNode node, LocalTask task, Channels output, StateRows old, StateCache cache)
      throws Exception {
    this.node = node;
    this.output = output;
    uid = node.getTransformationUID();
    marks = new long[node.getInEdges().size()];
    Arrays.fill(marks, Long.MIN_VALUE);
    queuedMarks = marks.clone();
    StreamOperatorFactory factory = InstantiationUtil.clone(node.getOperatorFactory());
    var config = new StreamConfig(new Configuration());
    config.setOperatorID(new OperatorID());
    config.setOperatorName(node.getOperatorName());
    config.setChainIndex(node.getId());
    config.setVertexID(node.getId());
    config.setNumberOfNetworkInputs(node.getTypeSerializersIn().length);
    config.setupNetworkInputs(node.getTypeSerializersIn());
    config.setTypeSerializerOut(node.getTypeSerializerOut());
    config.setStateBackendUsesManagedMemory(false);
    if (node.getStateKeySerializer() != null) {
      config.setStateKeySerializer(node.getStateKeySerializer());
      var selectors = node.getStatePartitioners();
      for (int i = 0; i < selectors.length; i++)
        if (selectors[i] != null) config.setStatePartitioner(i, selectors[i]);
    }
    config.serializeAllConfigs();
    operator =
        (StreamOperator)
            StreamOperatorFactoryUtil.createOperator(factory, task, config, output, null).f0;
    if (node.getStateKeySerializer() == null && old.get(uid, "key serializer") != null)
      throw new IllegalStateException("Removed key serializer for " + uid);
    backend = new RowBackend(uid, old, cache);
  }

  void open(LocalTask task, StateRows old) throws Exception {
    operator.initializeState(task.initializer(backend));
    operator.open();
    if (uid == null && backend.hasOperatorState())
      throw new IllegalArgumentException("Set uid on " + node.getOperatorName());
    if (operator instanceof TimestampsAndWatermarksOperator wm)
      generator = new GeneratorState(wm, uid, old, task.clock);
    if (uid != null) {
      byte[] inputs = old.get(uid, "watermarks");
      if (inputs != null) {
        if (inputs.length != marks.length * 8)
          throw new IllegalStateException("Changed input channels for " + uid);
        ByteBuffer buf = ByteBuffer.wrap(inputs);
        for (int i = 0; i < marks.length; i++) advance(i, new Watermark(buf.getLong()));
      }
    }
    System.arraycopy(marks, 0, queuedMarks, 0, marks.length);
    task.drain();
    backend.finishRestore();
  }

  private int port(int index) {
    return node.getInEdges().get(index).getTypeNumber() == 2 ? 2 : 1;
  }

  private long minimum(int port) {
    long min = Long.MAX_VALUE;
    for (int i = 0; i < marks.length; i++) if (port(i) == port) min = Math.min(min, marks[i]);
    return min;
  }

  private void advance(int index, Watermark mark) throws Exception {
    if (mark.getTimestamp() <= marks[index]) return;
    int port = port(index);
    long before = minimum(port);
    marks[index] = mark.getTimestamp();
    long after = minimum(port);
    if (after <= before) return;
    var next = new Watermark(after);
    if (operator instanceof OneInputStreamOperator one) one.processWatermark(next);
    else if (port == 1) ((TwoInputStreamOperator) operator).processWatermark1(next);
    else ((TwoInputStreamOperator) operator).processWatermark2(next);
  }

  Channels.Target channel(int index, Set<Stage> ready) {
    int port = port(index);
    TypeSerializer serializer = node.getTypeSerializersIn()[port - 1];
    ThrowingConsumer<StreamRecord<Object>, Exception> process =
        operator instanceof OneInputStreamOperator one
            ? RecordProcessorUtils.getRecordProcessor(one)
            : port == 1
                ? RecordProcessorUtils.getRecordProcessor1((TwoInputStreamOperator) operator)
                : RecordProcessorUtils.getRecordProcessor2((TwoInputStreamOperator) operator);
    var selectors = node.getStatePartitioners();
    org.apache.flink.api.java.functions.KeySelector selector =
        selectors == null || selectors.length < port ? null : selectors[port - 1];
    return new Channels.Target() {
      public void record(StreamRecord<?> record) throws Exception {
        StreamRecord copy = ((StreamRecord) record).copy(serializer.copy(record.getValue()));
        if (selector != null) {
          keys.add(selector.getKey(copy.getValue()));
          ready.add(Stage.this);
        }
        queue.add(() -> process.accept(copy));
      }

      public void watermark(Watermark mark) throws Exception {
        ready.add(Stage.this);
        queuedMarks[index] = Math.max(queuedMarks[index], mark.getTimestamp());
        queue.add(() -> advance(index, mark));
      }
    };
  }

  // The generator's saved maximum also survives a crash before the last chunk.
  void hold(boolean hold) {
    if (generator == null) return;
    output.holding = hold;
    if (!hold && generator.emitted() > Long.MIN_VALUE)
      output.emitWatermark(new Watermark(generator.emitted()));
  }

  void prefetchTimers(long time, Set<Queries.Key> wanted) {
    var due = new ArrayList<Object>();
    backend.due(false, time, due, operator);
    backend.prefetch(due, wanted);
  }

  void prefetch(Set<Queries.Key> wanted) {
    long watermark = Arrays.stream(queuedMarks).min().orElseThrow();
    if (watermark > Arrays.stream(marks).min().orElseThrow())
      backend.due(true, watermark, keys, operator);
    backend.prefetch(keys, wanted);
    keys.clear();
  }

  void run(LocalTask task, long time, boolean tick, boolean prepare) throws Exception {
    for (var input : queue) input.run();
    queue.clear();
    if (tick) task.clock.advance(task.clock.absoluteTimeMillis());
    task.drain();
    if (prepare) operator.prepareSnapshotPreBarrier(time);
  }

  void save(long time, StateRows rows) throws Exception {
    ((StreamOperatorStateHandler.CheckpointedStreamOperator) operator)
        .snapshotState(new StateSnapshotContextSynchronousImpl(time, time));
    if (uid == null) {
      if (backend.hasOperatorState())
        throw new IllegalArgumentException("Missing uid on " + node.getOperatorName());
      return;
    }
    var buf = ByteBuffer.allocate(8 * marks.length);
    for (long mark : marks) buf.putLong(mark);
    rows.put(uid, "watermarks", buf.array());
    if (generator != null) generator.save(rows);
    backend.save(rows);
  }

  void committed() {
    backend.committed();
  }

  void saveTimers(List<Host.Event> events) {
    backend.saveTimers(events);
  }

  public void close() throws Exception {
    operator.close();
  }
}

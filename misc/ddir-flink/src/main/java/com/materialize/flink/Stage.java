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
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.state.StateSnapshotContextSynchronousImpl;
import org.apache.flink.streaming.api.graph.*;
import org.apache.flink.streaming.api.operators.*;
import org.apache.flink.streaming.api.operators.async.AsyncWaitOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.io.RecordProcessorUtils;
import org.apache.flink.streaming.runtime.operators.TimestampsAndWatermarksOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.util.InstantiationUtil;
import org.apache.flink.util.function.ThrowingConsumer;
import org.apache.flink.util.function.ThrowingRunnable;

@SuppressWarnings({"rawtypes", "unchecked"})
final class Stage implements AutoCloseable {
  private static final int SLICE = 32768;
  private final StateCache cache;
  private int prefetched;
  private final RowBackend backend;
  private final String uid;
  private final StreamNode node;
  private final Exchange.Channel[] channels;
  private final LocalTask task;
  private final StreamOperator operator;
  private final long[] marks;
  private GeneratorState generator;
  private final List<ThrowingRunnable<Exception>> queue = new ArrayList<>();
  private final List<Bytes> keys = new ArrayList<>();
  private final long[] queuedMarks;
  private final Channels output;

  Stage(
      StreamNode node,
      LocalTask task,
      Channels output,
      StateRows old,
      StateCache cache,
      Exchange.Channel[] channels)
      throws Exception {
    this.node = node;
    this.channels = channels;
    this.task = task;
    this.cache = cache;
    this.output = output;
    uid = node.getTransformationUID();
    marks = new long[channels.length];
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

  void open(StateRows old) throws Exception {
    operator.initializeState(task.initializer(backend));
    operator.open();
    if (task.async != null) task.async.opened((AsyncWaitOperator<?, ?>) operator);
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
        // An unchanged async queue already contains every unconsumed watermark.
        boolean replay = task.async == null || old.get(uid, "redistributed") != null;
        for (int i = 0; i < marks.length; i++) {
          if (replay) advance(i, new Watermark(buf.getLong()));
          else marks[i] = buf.getLong();
        }
      }
    }
    System.arraycopy(marks, 0, queuedMarks, 0, marks.length);
    task.drain();
    backend.finishRestore();
  }

  private int port(int index) {
    return node.getInEdges().get(channels[index].edge()).getTypeNumber() == 2 ? 2 : 1;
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

  Channels.Target channel(int index, Set<Stage> ready) throws Exception {
    int port = port(index);

    ThrowingConsumer<StreamRecord<Object>, Exception> process =
        operator instanceof OneInputStreamOperator one
            ? RecordProcessorUtils.getRecordProcessor(one)
            : port == 1
                ? RecordProcessorUtils.getRecordProcessor1((TwoInputStreamOperator) operator)
                : RecordProcessorUtils.getRecordProcessor2((TwoInputStreamOperator) operator);
    var selectors = node.getStatePartitioners();
    boolean immutable =
        node.getStateKeySerializer() != null && node.getStateKeySerializer().isImmutableType();
    org.apache.flink.api.java.functions.KeySelector selector =
        selectors == null || selectors.length < port ? null : selectors[port - 1];
    if (selector != null) selector = InstantiationUtil.clone(selector);
    var keySelector = selector;
    return new Channels.Target() {
      public void record(StreamRecord<?> record) throws Exception {
        if (node.getStateKeySerializer() != null) {
          Object key = keySelector == null ? null : keySelector.getKey(record.getValue());
          Bytes bytes = backend.prepare(key);
          keys.add(bytes);
          if (keys.size() == SLICE) {
            var wanted = new LinkedHashSet<Queries.Key>(SLICE * 4 / 3 + 1);
            backend.prefetch(keys.subList(prefetched, SLICE), wanted);
            if (cache.startFirst(wanted)) prefetched = SLICE;
          }
          ready.add(Stage.this);
          if (immutable && bytes != null) {
            queue.add(
                () -> {
                  backend.hint(key, bytes);
                  process.accept((StreamRecord) record);
                });
            return;
          }
        }
        queue.add(() -> process.accept((StreamRecord) record));
      }

      public void watermark(Watermark mark) throws Exception {
        if (node.getStateKeySerializer() != null) keys.add(null);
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

  void prefetchTimers(long time, Set<Queries.Key> wanted, Queries.TimerReads reads) {
    backend.due(false, time, wanted, operator, reads);
  }

  void prefetch(Set<Queries.Key> wanted, Queries.TimerReads reads) {
    long watermark = Arrays.stream(queuedMarks).min().orElseThrow();
    if (watermark > Arrays.stream(marks).min().orElseThrow()) {
      backend.due(true, watermark, wanted, operator, reads);
    }
    int end = Math.min(keys.size(), SLICE);
    backend.prefetch(keys.subList(prefetched, end), wanted);
    prefetched = end;
  }

  void run(long time, boolean tick, boolean prepare) throws Exception {
    if (task.async != null) task.async.begin();
    for (int start = 0; start < queue.size(); start += SLICE) {
      int end = Math.min(start + SLICE, queue.size());
      Runnable fetch = null;
      if (end < keys.size()) {
        var wanted = new LinkedHashSet<Queries.Key>(SLICE * 4 / 3 + 1);
        backend.prefetch(keys.subList(end, Math.min(end + SLICE, keys.size())), wanted);
        fetch = cache.readAhead(wanted);
      }
      for (int i = start; i < end; i++) queue.get(i).run();
      if (fetch != null) fetch.run();
    }
    backend.hint(null, null);
    keys.clear();
    prefetched = 0;
    queue.clear();
    if (tick) task.clock.advance(task.clock.absoluteTimeMillis());
    if (task.async == null) task.drain();
    else task.async.finish();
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
    rows.put(uid, "channels", Exchange.Channel.layout(channels));
    rows.put(uid, "max", StateRows.number(Plan.max(node)));
    rows.put(uid, "width", StateRows.number(node.getParallelism()));
    if (generator != null) generator.save(rows);
    backend.save(rows);
    if (task.async != null) task.async.saved();
  }

  void submitted() {
    backend.submitted();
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

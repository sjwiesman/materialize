// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file at the root of this repository.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

package com.materialize.flink;

import java.util.*;
import java.util.concurrent.*;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.runtime.watermarkstatus.WatermarkStatus;
import org.apache.flink.types.*;

// Vertices execute in topological order. Subtasks of the same index reuse a thread and a cache.
final class Lane implements AutoCloseable {
  final int index;
  final ExecutorService thread;
  final Map<Integer, Channels> outputs = new HashMap<>();
  final Map<Integer, List<Exchange.Pipe>> inputs = new LinkedHashMap<>();
  private final Map<Integer, Stage> stages = new LinkedHashMap<>();
  private final List<LocalTask> tasks = new ArrayList<>();
  private final Set<Stage> ready = new LinkedHashSet<>();
  private final StateCache cache;
  final StepClock clock;
  private final Plan plan;
  final List<Input> pending = new ArrayList<>();
  private List<Host.Event> events = new ArrayList<>();
  boolean failed;
  boolean resetValves;
  StateRows metadata;
  long bytes;

  Lane(int index, Plan plan, Queries queries, long capacity, long time, AsyncIo async) {
    this.index = index;
    this.plan = plan;
    this.thread = Executors.newSingleThreadExecutor(r -> new Thread(r, "flink-subtask-" + index));
    this.cache = new StateCache(new Queries(queries), capacity);
    clock = new StepClock(time);
    for (var node : plan.order)
      if (node.getParallelism() > index) {
        outputs.put(
            node.getId(),
            plan.async.contains(node.getId())
                ? async.new Mailbox(thread, node.getTypeSerializerOut())
                : new Channels());
        inputs.put(node.getId(), new ArrayList<>());
      }
  }

  void open(StateRows saved, Optional<Long> checkpoint, Map<String, List<byte[]>> records)
      throws Exception {
    for (var node : plan.order) {
      int id = node.getId();
      var pipes = inputs.get(id);
      if (pipes == null || plan.sources.containsKey(id)) continue;
      var sink = plan.sinks.get(id);
      if (sink != null) {
        for (var pipe : pipes)
          pipe.target =
              new Channels.Target() {
                public void record(StreamRecord<?> record) {
                  events.add(Ddir.event(sink, (Row) record.getValue()));
                }

                public void watermark(Watermark mark) {}

                public void status(WatermarkStatus status) {}
              };
        continue;
      }
      var channels = pipes.stream().map(p -> p.channel).toArray(Exchange.Channel[]::new);
      var old =
          saved.restore(
              node.getTransformationUID(),
              index,
              node.getParallelism(),
              channels,
              records == null ? null : records.get(node.getTransformationUID()));
      var task =
          new LocalTask(
              plan,
              clock,
              checkpoint,
              node,
              index,
              outputs.get(id) instanceof AsyncIo.Mailbox mailbox ? mailbox : null);
      tasks.add(task);
      Stage stage =
          new Stage(node, task, outputs.get(id), old, cache, channels, plan.valves.contains(id));
      stages.put(id, stage);
      try {
        stage.open(old);
        if (plan.valves.contains(id)
            && old.get(node.getTransformationUID(), "reset valves") != null) resetValves = true;
        if (stage.queued()) ready.add(stage);
      } catch (Exception e) {
        cache.queries.check();
        throw new IllegalStateException(
            "Cannot initialize "
                + node.getTransformationUID()
                + " ("
                + node.getOperatorName()
                + "). Check state serializers and uid. "
                + e.getMessage(),
            e);
      }
      for (int i = 0; i < pipes.size(); i++) pipes.get(i).target = stage.channel(i, ready);
    }
  }

  void announce() {
    for (var stage : stages.values()) stage.announce();
  }

  void drain(int id) throws Exception {
    var pipes = inputs.get(id);
    if (pipes != null) for (var pipe : pipes) pipe.drain();
  }

  int start;
  long processed;

  int end(long time) {
    int low = start, high = pending.size();
    while (low < high) {
      int mid = (low + high) >>> 1;
      if (pending.get(mid).time() <= time) low = mid + 1;
      else high = mid;
    }
    return low;
  }

  void process(long time) {
    int end = end(time);
    var rows = pending.subList(start, end);
    processed = 0;
    for (var input : rows) {
      var out = outputs.get(plan.inputs.get(input.name()));
      long copies = input.diff() < 0 ? Math.negateExact(input.diff()) : input.diff();
      processed = Math.addExact(processed, copies);
      for (long i = 0; i < copies; i++)
        out.collect(new StreamRecord<>(i == copies - 1 ? input.row() : copy(input)));
    }
    start = end;
    if (start == pending.size()) {
      pending.clear();
      start = 0;
    }
  }

  private Row copy(Input input) {
    var row = Row.copy(input.row());
    for (int i = 0; i < row.getArity(); i++)
      if (row.getField(i) instanceof byte[] bytes) row.setField(i, bytes.clone());
    return row;
  }

  void hold(boolean hold) {
    for (var stage : stages.values()) stage.hold(hold);
  }

  private void prefetch(Long time) {
    var wanted = new LinkedHashSet<Queries.Key>();
    var timers = cache.queries.new TimerReads();
    if (time != null) for (var stage : stages.values()) stage.prefetchTimers(time, wanted, timers);
    for (var stage : ready) stage.prefetch(wanted, timers);
    timers.finish();
    ready.clear();
    cache.prefetch(wanted);
  }

  void tick(long time) throws Exception {
    prefetch(time);
    clock.advance(time);
    for (var task : tasks) task.drain();
  }

  void run(int id, long time, boolean tick, boolean prepare) throws Exception {
    var stage = stages.get(id);
    if (stage == null) return;
    if (!ready.isEmpty()) prefetch(null);
    stage.run(time, tick, prepare);
  }

  private int timed;

  void save(long time) throws Exception {
    metadata = new StateRows();
    for (var stage : stages.values()) stage.save(time, metadata);
    cache.queries.check();
    cache.save(events);
    for (var stage : stages.values()) stage.saveTimers(events);
    for (; timed < events.size(); timed++) {
      var event = events.get(timed);
      bytes += event.estimate();
      events.set(timed, event.timed(time));
    }
  }

  void metadata(List<Host.Event> changes, long time) {
    for (var e : changes) {
      events.add(e.timed(time));
      bytes += e.estimate();
    }
    timed = events.size();
  }

  CompletableFuture<List<CommitBody.Frame>> submit(long after, long at) {
    var batch = events;
    events = new ArrayList<>();
    timed = 0;
    bytes = 0;
    return CompletableFuture.supplyAsync(
        () -> {
          cache.submitted();
          for (var stage : stages.values()) stage.submitted();
          return CommitBody.encode(after, at, batch);
        },
        thread);
  }

  void committed(long time) {
    for (var stage : stages.values()) stage.committed();
    cache.committed(time);
  }

  void check() throws Exception {
    cache.queries.check();
  }

  public void close() throws Exception {
    var resources = new ArrayList<AutoCloseable>();
    // A failed callback leaves its record in flight. Flink's async state operators
    // wait for it forever on close unless the task has been cancelled.
    if (failed) for (var task : tasks) resources.add(task::cancel);
    resources.addAll(stages.values());
    resources.add(cache.queries);
    for (var task : tasks) resources.add(() -> task.cleanUp(null));
    org.apache.flink.util.IOUtils.closeAll(resources);
  }
}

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
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.types.*;

final class Worker implements AutoCloseable {
  static final long DEFAULT_CACHE_MB = 256;

  record Options(String schema, String job, boolean existing, boolean allowRemoved, long cacheMb) {
    Options(String schema, String job, boolean existing, boolean allowRemoved) {
      this(schema, job, existing, allowRemoved, DEFAULT_CACHE_MB);
    }

    Options {
      if (cacheMb < 0) throw new IllegalArgumentException("Negative --cache-mb");
    }
  }

  private final Plan plan;
  private final Options options;
  private final LocalTask task;
  private final Map<Integer, Channels> outputs = new HashMap<>();
  private final Map<Integer, Stage> stages = new LinkedHashMap<>();
  private final List<Host.Event> events = new ArrayList<>();
  private final StateRows state;
  private final StateCache cache;

  static void run(Plan plan, Options options, Host host) throws Exception {
    long last = host.start(plan.manifest(options.schema));
    var queries = new Queries(host, last);
    try {
      execute(plan, options, host, queries);
    } catch (Exception e) {
      queries.check();
      throw e;
    }
  }

  private static void execute(Plan plan, Options options, Host host, Queries queries)
      throws Exception {
    var state = StateRows.read(queries);
    boolean resume = state.get("", options.job) != null;
    if (!resume && !state.data.isEmpty())
      throw new IllegalStateException("Host belongs to a different job");
    for (var key : state.data.keySet())
      if (!key.uid().isEmpty() && !plan.operators.contains(key.uid()) && !options.allowRemoved)
        throw new IllegalStateException("State for removed operator " + key.uid());
    try (var worker = new Worker(plan, options, state, queries)) {
      worker.open();
      try (var cursor =
          host.follow(plan.inputs.keySet(), resume ? Math.addExact(queries.at, 1) : null)) {
        boolean skip = !resume && !options.existing;
        List<Input> pending = new ArrayList<>();
        Host.Cut cut;
        while ((cut = cursor.next()) != null) {
          if (cut.upper() == null)
            throw new IllegalStateException("Finished inputs have no finite commit position");
          if (!skip) worker.decode(cut, pending);
          skip = false;
          long time = cut.upper() - 1;
          // A bootstrap snapshot can precede installation. Keep it until a commit can advance.
          if (time <= queries.at) continue;
          worker.step(host, time, pending);
          pending.clear();
        }
      }
    }
  }

  private Worker(Plan plan, Options options, StateRows state, Queries queries) throws Exception {
    this.plan = plan;
    this.options = options;
    this.state = state;
    long last = queries.at;
    cache = new StateCache(queries, Math.multiplyExact(options.cacheMb, 1048576L));
    byte[] saved = state.get("", options.job);
    long clock = saved == null ? last : ByteBuffer.wrap(saved).getLong();
    if (clock != last) throw new IllegalStateException("Job position does not match log");
    task =
        new LocalTask(
            plan.graph, new StepClock(clock), saved == null ? Optional.empty() : Optional.of(last));
  }

  private void open() throws Exception {
    for (var node : plan.order) {
      int id = node.getId();
      var out = new Channels();
      outputs.put(id, out);
      if (plan.sinks.containsKey(id) || plan.sources.containsKey(id)) continue;
      Stage stage = new Stage(node, task, out, state, cache);
      stages.put(id, stage);
      try {
        stage.open(task, state);
      } catch (Exception e) {
        throw new IllegalStateException(
            "Cannot initialize "
                + node.getTransformationUID()
                + " ("
                + node.getOperatorName()
                + "). Check state serializers and uid. "
                + e.getMessage(),
            e);
      }
    }
    state.data.keySet().removeIf(k -> !k.uid().isEmpty() && k.name().startsWith("timer:"));
    // Wire only after restoring each operator's input watermarks.
    for (var node : plan.order) {
      int id = node.getId();
      for (int i = 0; i < node.getInEdges().size(); i++) {
        var edge = node.getInEdges().get(i);
        var sink = plan.sinks.get(id);
        Channels.Target target =
            sink == null
                ? stages.get(id).channel(i)
                : new Channels.Target() {
                  public void record(StreamRecord<?> r) {
                    events.add(Ddir.event(sink, (Row) r.getValue()));
                  }

                  public void watermark(Watermark mark) {}
                };
        outputs.get(edge.getSourceId()).links.add(new Channels.Link(edge.getOutputTag(), target));
      }
    }
  }

  private record Input(long time, String name, Row row, Object order, String key, long diff) {}

  private void decode(Host.Cut cut, List<Input> pending) {
    cut.changes()
        .forEach(
            (name, changes) -> {
              var source = plan.sources.get(plan.inputs.get(name));
              for (var change : changes) {
                Row row = new Ddir(change.key()).row(source.columns);
                if (change.diff() < 0) {
                  if (!source.deletes)
                    throw new IllegalStateException(
                        "Retraction on " + name + " without withDeletes()");
                  row.setKind(RowKind.DELETE);
                }
                Object order = source.order < 0 ? null : row.getField(source.order);
                pending.add(
                    new Input(change.time(), name, row, order, change.key(), change.diff()));
              }
            });
  }

  @SuppressWarnings({"rawtypes", "unchecked"})
  private static int compareOrder(Object x, Object y) {
    if (x instanceof byte[] a && y instanceof byte[] b) return Arrays.compareUnsigned(a, b);
    return ((Comparable) x).compareTo(y);
  }

  private void step(Host host, long time, List<Input> pending) throws Exception {
    pending.sort(
        Comparator.comparingLong(Input::time)
            .thenComparing(Input::name)
            .thenComparing(Input::order, Comparator.nullsFirst(Worker::compareOrder))
            .thenComparing(Input::key));
    for (var input : pending) {
      var out = outputs.get(plan.inputs.get(input.name));
      long copies = input.diff < 0 ? Math.negateExact(input.diff) : input.diff;
      for (long i = 0; i < copies; i++) out.collect(new StreamRecord<>(input.row));
    }
    for (var stage : stages.values()) stage.prefetchTimers(time);
    task.clock.advance(time);
    task.drain();
    for (var stage : stages.values()) {
      stage.run(task, time);
      task.drain();
    }
    StateRows next = new StateRows();
    next.put("", options.job, StateRows.number(time));
    for (var stage : stages.values()) stage.save(time, next);
    state.update(next, events);
    cache.queries.check();
    cache.save(events);
    long committed = host.commit(cache.queries.at, time, events);
    if (committed != time)
      throw new IllegalStateException("Expected commit at " + time + " but got " + committed);
    cache.committed(time);
    events.clear();
  }

  public void close() throws Exception {
    try {
      for (var stage : stages.values()) stage.close();
    } finally {
      task.cleanUp(null);
    }
  }
}

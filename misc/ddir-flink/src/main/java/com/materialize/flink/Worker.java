// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file at the root of this repository.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

package com.materialize.flink;

import java.io.IOException;
import java.util.*;
import java.util.concurrent.*;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.types.*;

final class Worker implements AutoCloseable {
  static final long DEFAULT_CACHE_MB = 256;

  static final int GROUP_ROWS = 50_000;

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
  private final Set<Stage> ready = new LinkedHashSet<>();
  private final ExecutorService writer = Executors.newSingleThreadExecutor();
  private CompletableFuture<Long> flight;
  private long submitted;
  private List<Host.Event> events = new ArrayList<>();
  private long groupBytes;
  private final StateRows state;
  private final StateCache cache;

  static void run(Plan plan, Options options, Host host) throws Exception {
    run(plan, options, host, 50000);
  }

  static void run(Plan plan, Options options, Host host, int chunkSize) throws Exception {
    long last = host.start(plan.manifest(options.schema));
    var queries = new Queries(host, last);
    try {
      execute(plan, options, host, queries, chunkSize);
    } catch (Exception e) {
      queries.check();
      throw e;
    } finally {
      queries.close();
    }
  }

  private static void execute(Plan plan, Options options, Host host, Queries queries, int chunkSize)
      throws Exception {
    var state = StateRows.read(queries);
    boolean resume = state.get("", options.job) != null;
    if (!resume && !state.data.isEmpty())
      throw new IllegalStateException("Host belongs to a different job");
    for (var key : state.data.keySet())
      if (!key.uid().isEmpty() && !plan.operators.contains(key.uid()) && !options.allowRemoved)
        throw new IllegalStateException("State for removed operator " + key.uid());
    Progress saved = Progress.read(state.get("", options.job), queries.at);
    boolean parts = resume ? saved.partial() : options.existing;
    Long from = parts ? null : Math.addExact(resume ? saved.input() : host.now(), 1);
    try (var worker = new Worker(plan, options, state, queries, saved)) {
      worker.open();
      try (var cursor =
          host.follow(plan.inputs.keySet(), from, parts && resume ? saved.input() : null)) {
        var pending = new ArrayList<Input>();
        if (parts) worker.snapshot(host, cursor, saved, chunkSize, pending);
        worker.live(host, cursor, pending);
      }
    }
  }

  private void snapshot(
      Host host, Host.Cursor cursor, Progress saved, int minimum, List<Input> pending)
      throws Exception {
    try (var rows = new Snapshot(plan, minimum)) {
      rows.read(cursor);
      if (saved != null && (saved.input() != rows.time || saved.total() != rows.total))
        throw new IllegalStateException("Snapshot changed on resume");
      long size = saved != null ? saved.size() : Math.max(minimum, 1 + (rows.total - 1) / 64);
      long done = saved != null ? saved.done() : 0;
      if (saved == null && rows.time <= cache.queries.at) {
        if (rows.total > size)
          throw new HttpHost.Retry(new IOException("Waiting for a snapshot after installation"));
        pending.addAll(rows.take(rows.total, false));
        return;
      }
      long commit = saved == null ? rows.time : Math.incrementExact(cache.queries.at);
      long chunks = Math.max(1, 1 + (rows.total - done - 1) / size);
      if (chunks > 64 || Math.addExact(commit, chunks - 1) - rows.time > 100)
        throw new IllegalStateException("Snapshot beyond retention margin");
      rows.take(done, true);
      do {
        long count = Math.min(size, rows.total - done);
        var inputs = rows.take(count, false);
        done += count;
        var position =
            new Progress(
                rows.time,
                commit,
                done,
                size,
                rows.total,
                done == rows.total ? rows.time : task.clock.absoluteTimeMillis());
        step(position, inputs);
        submit(host, commit);
        acknowledge();
        commit++;
      } while (done < rows.total);
    }
  }

  private void live(Host host, Host.Cursor cursor, List<Input> pending) throws Exception {
    Host.Cut cut;
    long rows = 0;
    int steps = 0;
    long previous = cache.queries.at;
    while (true) {
      if (flight != null && !cursor.ready()) {
        cursor.awaitInputOr(flight);
        if (flight.isDone()) acknowledge();
      }
      cut = cursor.next();
      if (cut == null) {
        acknowledge();
        return;
      }
      if (cut.upper() == null)
        throw new IllegalStateException("Finished inputs have no finite commit position");
      cut.changes()
          .forEach(
              (name, changes) -> {
                for (var change : changes) {
                  var input = Input.decode(plan, change.time(), name, change.key(), change.diff());
                  if (change.diff() < 0) {
                    if (!plan.sources.get(plan.inputs.get(name)).deletes)
                      throw new IllegalStateException(
                          "Retraction on " + name + " without withDeletes()");
                    input.row().setKind(RowKind.DELETE);
                  }
                  pending.add(input);
                }
              });
      long time = cut.upper() - 1;
      // The first live cuts can fall within the commit times used by the snapshot.
      if (time <= previous) continue;
      pending.sort(Input.ORDER);
      // The host joins changes that waited into one cut. Splitting it at the times of its rows lets
      // the commit of one part overlap with the next.
      for (int start = 0, end; start < pending.size() || previous < time; start = end) {
        end = part(pending, start, previous);
        long at = end == pending.size() ? time : pending.get(end - 1).time();
        var inputs = pending.subList(start, end);
        step(Progress.complete(at), inputs);
        for (var input : inputs) rows = Math.addExact(rows, Math.abs(input.diff()));
        previous = at;
        steps++;
        if (steps >= 64
            || rows >= GROUP_ROWS
            || groupBytes >= 8L * 1024 * 1024
            || (at == time && !cursor.ready())) {
          submit(host, previous);
          steps = 0;
          rows = 0;
        }
      }
      pending.clear();
    }
  }

  /** The end of the next part of a sorted cut. It never divides the rows of one time. */
  private static int part(List<Input> pending, int start, long previous) {
    int end = Math.min(start + GROUP_ROWS, pending.size());
    while (end < pending.size()
        && (pending.get(end - 1).time() <= previous
            || pending.get(end).time() == pending.get(end - 1).time())) end++;
    return end;
  }

  private Worker(Plan plan, Options options, StateRows state, Queries queries, Progress saved)
      throws Exception {
    this.plan = plan;
    this.options = options;
    this.state = state;
    long last = queries.at;
    cache = new StateCache(queries, Math.multiplyExact(options.cacheMb, 1048576L));

    long clock = saved == null ? last : saved.clock();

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

    // Wire only after restoring each operator's input watermarks.
    for (var node : plan.order) {
      int id = node.getId();
      for (int i = 0; i < node.getInEdges().size(); i++) {
        var edge = node.getInEdges().get(i);
        var sink = plan.sinks.get(id);
        Channels.Target target =
            sink == null
                ? stages
                    .get(id)
                    .channel(
                        i,
                        ready,
                        plan.sources.containsKey(edge.getSourceId())
                            && plan.graph.getStreamNode(edge.getSourceId()).getOutEdges().size()
                                == 1)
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

  private Row copy(Input input) {
    var row = Row.copy(input.row());
    for (int i = 0; i < row.getArity(); i++)
      if (row.getField(i) instanceof byte[] bytes) row.setField(i, bytes.clone());
    return row;
  }

  private void processingTimers(long clock, Set<Queries.Key> wanted, Queries.TimerReads timers) {
    for (var stage : stages.values()) stage.prefetchTimers(clock, wanted, timers);
  }

  private void step(Progress position, List<Input> pending) throws Exception {
    int first = events.size();
    long time = position.commit();
    boolean split = position.total() > position.size();
    var timers = cache.queries.new TimerReads();
    var wanted = new LinkedHashSet<Queries.Key>();
    if (!split) processingTimers(position.clock(), wanted, timers);
    for (var input : pending) {
      var out = outputs.get(plan.inputs.get(input.name()));
      long copies = input.diff() < 0 ? Math.negateExact(input.diff()) : input.diff();
      for (long i = 0; i < copies; i++)
        out.collect(new StreamRecord<>(i == copies - 1 ? input.row() : copy(input)));
    }
    if (split) {
      for (var stage : stages.values()) stage.hold(true);
      runStages(time, false, position.partial());
      if (!position.partial()) {
        for (var stage : stages.values()) stage.hold(false);
        processingTimers(position.clock(), wanted, timers);
      }
    }
    if (!position.partial()) {
      prefetch(wanted, timers);
      task.clock.advance(position.clock());
      task.drain();
      runStages(time, true, true);
    }
    StateRows next = new StateRows();
    next.put("", options.job, position.bytes());
    for (var stage : stages.values()) stage.save(time, next);

    cache.queries.check();
    cache.save(events);
    for (var stage : stages.values()) stage.saveTimers(events);
    cache.queries.saveIds(next);
    state.update(next, events);
    for (int i = first; i < events.size(); i++) {
      var event = events.get(i);
      groupBytes += event.estimate();
      events.set(i, event.timed(time));
    }
  }

  private void prefetch(Set<Queries.Key> wanted, Queries.TimerReads timers) {
    for (var stage : ready) stage.prefetch(wanted, timers);
    timers.finish();
    ready.clear();
    cache.prefetch(wanted);
  }

  private void runStages(long time, boolean tick, boolean prepare) throws Exception {
    for (var stage : stages.values()) {
      if (!ready.isEmpty()) prefetch(new LinkedHashSet<>(), cache.queries.new TimerReads());
      stage.run(task, time, tick, prepare);
      task.drain();
    }
  }

  private void submit(Host host, long time) throws Exception {
    cache.queries.check();
    acknowledge();
    var batch = events;
    long after = cache.queries.at;
    events = new ArrayList<>();
    groupBytes = 0;
    cache.submitted();
    for (var stage : stages.values()) stage.submitted();
    submitted = time;
    flight =
        CompletableFuture.supplyAsync(
            () -> {
              try {
                return host.commit(after, time, batch);
              } catch (Exception e) {
                throw new CompletionException(e);
              }
            },
            writer);
  }

  private void acknowledge() throws Exception {
    if (flight == null) return;
    long committed;
    try {
      committed = flight.get();
    } catch (ExecutionException e) {
      if (e.getCause() instanceof Exception cause) throw cause;
      if (e.getCause() instanceof Error error) throw error;
      throw e;
    }
    if (committed != submitted)
      throw new IllegalStateException("Expected commit at " + submitted + " but got " + committed);
    flight = null;
    for (var stage : stages.values()) stage.committed();
    cache.committed(committed);
  }

  public void close() throws Exception {
    writer.shutdown();
    if (flight != null) flight.handle((r, e) -> null).join();
    try {
      for (var stage : stages.values()) stage.close();
    } finally {
      task.cleanUp(null);
    }
  }
}

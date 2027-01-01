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
import org.apache.flink.types.*;
import org.apache.flink.util.ExecutorUtils;
import org.apache.flink.util.IOUtils;

final class Worker implements AutoCloseable {
  static final long DEFAULT_CACHE_MB = 256;

  static final int GROUP_ROWS = 50_000;

  record Options(
      String schema,
      String job,
      boolean existing,
      boolean allowRemoved,
      long cacheMb,
      boolean asyncDrain) {
    Options(String schema, String job, boolean existing, boolean allowRemoved, long cacheMb) {
      this(schema, job, existing, allowRemoved, cacheMb, false);
    }

    Options(String schema, String job, boolean existing, boolean allowRemoved) {
      this(schema, job, existing, allowRemoved, DEFAULT_CACHE_MB);
    }

    Options {
      if (cacheMb < 0) throw new IllegalArgumentException("Negative --cache-mb");
    }
  }

  private final Plan plan;
  private final Options options;
  private final Host host;
  private final Queries queries;
  private final AsyncIo async;
  private StateRows state;
  private final List<Lane> lanes = new ArrayList<>();
  private final ExecutorService writer = Executors.newSingleThreadExecutor();
  private final ScheduledExecutorService renewal = Executors.newSingleThreadScheduledExecutor();
  private final String holder = UUID.randomUUID().toString();
  private volatile Exception expired;
  private volatile Host.Position last;
  private CompletableFuture<Long> flight;
  private Host.Position submitted;
  private Host.Layout layout;

  static void run(Plan plan, Options options, Host host) throws Exception {
    run(plan, options, host, GROUP_ROWS);
  }

  static void run(Plan plan, Options options, Host host, int chunkSize) throws Exception {
    var last = host.start(plan.manifest(options.schema));
    try (var worker = new Worker(plan, options, host, last)) {
      try {
        worker.execute(chunkSize);
      } catch (Exception e) {
        worker.queries.check();
        for (var lane : worker.lanes) lane.check();
        if (worker.async != null && worker.async.failure.getNow(null) instanceof Exception failure)
          throw failure;
        throw e;
      }
    }
  }

  private Worker(Plan plan, Options options, Host host, Host.Position last) throws Exception {
    this.plan = plan;
    this.options = options;
    this.host = host;
    this.last = last;
    host.hold(last.at(), holder);
    queries = new Queries(host, last.at());
    async = plan.async.isEmpty() ? null : new AsyncIo(options.asyncDrain);
  }

  private void execute(int chunkSize) throws Exception {
    renewal.scheduleWithFixedDelay(
        () -> {
          try {
            host.hold(last.at(), holder);
          } catch (Exception e) {
            expired = e;
            if (async != null) async.failure.complete(e);
          }
        },
        20,
        20,
        TimeUnit.SECONDS);
    state = StateRows.read(queries);
    plan.restoreMaxima(state);
    boolean resume = state.get("", options.job) != null;
    if (!resume && !state.data.isEmpty())
      throw new IllegalStateException("Host belongs to a different job");
    for (var key : state.data.keySet())
      if (!key.uid().isEmpty() && !plan.operators.contains(key.uid()) && !options.allowRemoved)
        throw new IllegalStateException("State for removed operator " + key.uid());
    Progress saved = Progress.read(state.get("", options.job), last.at());
    boolean parts = resume ? saved.partial() : options.existing;
    for (int i = 0; i < plan.width; i++)
      lanes.add(
          new Lane(
              i,
              plan,
              queries,
              Math.multiplyExact(options.cacheMb, 1048576L) / plan.width,
              saved == null ? last.at() : saved.clock(),
              async));
    // Restore each operator's input watermarks before connecting its outputs.
    var links = wire();
    var records = async == null ? null : state.asyncRecords(plan);
    each(l -> l.open(state, resume ? Optional.of(last.at()) : Optional.empty(), records));
    if (records != null) records.clear();
    links.forEach(Runnable::run);
    if (!plan.valves.isEmpty() && lanes.stream().anyMatch(l -> l.resetValves)) each(Lane::announce);
    if (!parts && !resume) {
      long start = Math.max(host.now(), Math.incrementExact(last.at()));
      step(Progress.complete(start));
      submit(start);
      acknowledge();
    }
    Long from = parts ? null : Math.incrementExact(resume ? saved.input() : last.at());
    var current = Host.Layout.of(plan.frames, plan.sources.values());
    layout = parts && resume ? new Host.Layout(saved.offsets().length, saved.by()) : current;
    try (var cursor =
        host.follow(plan.sources.values(), from, parts && resume ? saved.input() : null, layout)) {
      if (parts) snapshot(cursor, saved, chunkSize);
      if (layout.equals(current)) {
        live(cursor);
        return;
      }
    }
    layout = current;
    try (var cursor =
        host.follow(plan.sources.values(), Math.incrementExact(saved.input()), null, layout)) {
      live(cursor);
    }
  }

  private List<Runnable> wire() throws Exception {
    var links = new ArrayList<Runnable>();
    for (var node : plan.order) {
      var inputs =
          lanes.stream().limit(node.getParallelism()).map(l -> l.inputs.get(node.getId())).toList();
      for (int i = 0; i < node.getInEdges().size(); i++) {
        var edge = node.getInEdges().get(i);
        var producer = plan.graph.getStreamNode(edge.getSourceId());
        boolean owned =
            plan.sources.containsKey(producer.getId()) && producer.getOutEdges().size() == 1;
        for (int j = 0; j < producer.getParallelism(); j++) {
          var output = lanes.get(j).outputs.get(producer.getId());
          var link =
              new Channels.Link(
                  edge.getOutputTag(),
                  new Exchange(edge, node, i, j, producer.getParallelism(), owned, inputs));
          links.add(() -> output.links.add(link));
        }
      }
    }
    return links;
  }

  private interface Action {
    void run(Lane lane) throws Exception;
  }

  private static <T> T result(Future<T> future) throws Exception {
    try {
      return future.get();
    } catch (ExecutionException e) {
      if (e.getCause() instanceof Exception ex) throw ex;
      if (e.getCause() instanceof Error error) throw error;
      throw e;
    }
  }

  private void each(Action action) throws Exception {
    var jobs = new ArrayList<Future<Void>>();
    for (var lane : lanes)
      jobs.add(
          lane.thread.submit(
              () -> {
                try {
                  action.run(lane);
                } catch (Throwable e) {
                  lane.failed = true;
                  if (async != null) async.failure.complete(e);
                  throw e;
                }
                return null;
              }));
    // A failed snapshot must still wait for other threads to finish using their spill files.
    Throwable failure = null;
    for (var job : jobs) {
      while (true) {
        try {
          job.get();
          break;
        } catch (InterruptedException e) {
          if (async != null) async.failure.complete(e);
          if (failure == null) failure = e;
        } catch (ExecutionException e) {
          if (failure == null) failure = e.getCause();
          break;
        }
      }
    }
    if (failure instanceof Exception e) throw e;
    if (failure instanceof Error e) throw e;
  }

  private List<Host.Cut> read(Host.Cursor cursor) throws Exception {
    var work = new ArrayList<Future<Host.Cut>>();
    for (int i = 0; i < layout.frames(); i++) {
      if (flight != null) {
        if (!cursor.ready()) {
          if (async == null) cursor.awaitInputOr(flight);
          else cursor.awaitInputOr(flight, async.failure);
        }
        if (flight.isDone()) acknowledge();
      }
      if (async != null) {
        if (flight == null && !cursor.ready()) cursor.awaitInputOr(null, async.failure);
        async.check();
      }
      var frame = cursor.next();
      if (frame == null) {
        if (i == 0) return List.of();
        throw new HttpHost.Retry(new IOException("Incomplete cut"));
      }
      work.add(lanes.get(i % plan.frames).thread.submit(frame::decode));
    }
    var cuts = new ArrayList<Host.Cut>();
    for (var job : work) {
      var cut = result(job);
      if (cut.upper() == null)
        throw new IllegalStateException("Finished inputs have no finite commit position");
      if (!cuts.isEmpty() && !cuts.get(0).upper().equals(cut.upper()))
        throw new IllegalStateException("Frame upper mismatch");
      cuts.add(cut);
    }
    return cuts;
  }

  private Lane sourceLane(int frame, String name) {
    var node = plan.graph.getStreamNode(plan.inputs.get(name));
    return lanes.get(frame % node.getParallelism());
  }

  private void distribute(List<Host.Cut> cuts) {
    for (int i = 0; i < cuts.size(); i++) {
      for (var changes : cuts.get(i).changes().entrySet()) {
        sourceLane(i, changes.getKey()).pending.addAll(changes.getValue());
      }
    }
  }

  private void snapshot(Host.Cursor cursor, Progress saved, int minimum) throws Exception {
    var runs = new ArrayList<Snapshot>();
    for (int i = 0; i < layout.frames(); i++) runs.add(new Snapshot(cursor, minimum));
    try {
      long time = -1;
      while (true) {
        var cuts = read(cursor);
        if (cuts.isEmpty()) throw new HttpHost.Retry(new IOException("Incomplete snapshot"));
        long upper = cuts.get(0).upper();
        if (cuts.stream().allMatch(c -> c.changes().isEmpty())) {
          if (time != -1 && upper != time + 1) throw new IOException("Snapshot changed time");
          time = upper - 1;
          break;
        }
        if (time != -1 && upper != time) throw new IOException("Missing end of snapshot");
        time = upper;
        each(
            l -> {
              for (int i = l.index; i < runs.size(); i += lanes.size()) {
                runs.get(i).add(cuts.get(i));
              }
            });
      }
      long start = time;
      long[] offsets = saved == null ? new long[runs.size()] : saved.offsets().clone();
      each(
          l -> {
            for (int i = l.index; i < runs.size(); i += lanes.size()) {
              var run = runs.get(i);
              run.finish(start);
              if (offsets[i] > run.total)
                throw new IllegalStateException("Snapshot changed on resume");
              run.take(offsets[i], true);
            }
          });
      long total = runs.stream().mapToLong(r -> r.total).reduce(0, Math::addExact);
      if (saved != null && (saved.input() != time || saved.total() != total))
        throw new IllegalStateException("Snapshot changed on resume");
      long size = saved != null ? saved.size() : Math.max(minimum, 1 + (total - 1) / 64);
      long done = saved != null ? saved.done() : 0;
      long commit = saved == null ? time : Math.incrementExact(last.at());
      long chunks = Math.max(1, 1 + (total - done - 1) / size);
      if (chunks > 64 || Math.addExact(commit, chunks - 1) - time > 100)
        throw new IllegalStateException("Snapshot beyond retention margin");
      if (commit <= last.at() && total > size)
        throw new HttpHost.Retry(new IOException("Waiting for a snapshot after installation"));
      boolean merge =
          plan.sources.keySet().stream()
              .anyMatch(id -> plan.graph.getStreamNode(id).getParallelism() < runs.size());
      do {
        long count = Math.min(size, total - done);
        if (merge) mergeChunk(runs, offsets, count);
        else parallelChunk(runs, offsets, count);
        done += count;
        if (commit <= last.at()) return;
        step(
            new Progress(
                time,
                commit,
                done,
                size,
                total,
                done == total ? time : lanes.get(0).clock.absoluteTimeMillis(),
                layout.by(),
                offsets));
        submit(commit);
        acknowledge();
        commit++;
      } while (done < total);
    } finally {
      IOUtils.closeAll(runs);
    }
  }

  // A subtask can receive several frames, including after rescaling. Cut the sorted
  // stream before distributing it so a later chunk cannot contain an earlier row.
  private void mergeChunk(List<Snapshot> runs, long[] offsets, long remaining) throws IOException {
    var heads =
        new PriorityQueue<Integer>(Comparator.comparing(i -> runs.get(i).head(), Input.ORDER));
    for (int i = 0; i < runs.size(); i++) if (offsets[i] < runs.get(i).total) heads.add(i);
    while (remaining > 0) {
      int i = heads.remove();
      var row = runs.get(i).takeHead(remaining);
      sourceLane(i, row.name()).pending.add(row);
      offsets[i] += row.diff();
      remaining -= row.diff();
      if (offsets[i] < runs.get(i).total) heads.add(i);
    }
  }

  private void parallelChunk(List<Snapshot> runs, long[] offsets, long remaining) throws Exception {
    long[] counts = new long[runs.size()];
    while (remaining > 0) {
      int active = 0;
      for (int i = 0; i < counts.length; i++) if (offsets[i] < runs.get(i).total) active++;
      long quota = Math.max(1, remaining / active);
      for (int i = 0; i < counts.length && remaining > 0; i++) {
        long n = Math.min(Math.min(quota, remaining), runs.get(i).total - offsets[i]);
        counts[i] += n;
        remaining -= n;
        offsets[i] += n;
      }
    }
    each(
        l -> {
          if (l.index < runs.size())
            l.pending.addAll(runs.get(l.index).take(counts[l.index], false));
        });
  }

  private void live(Host.Cursor cursor) throws Exception {
    long rows = 0, previous = last.at();
    int steps = 0;
    while (true) {
      var cuts = read(cursor);
      if (cuts.isEmpty()) {
        if (steps > 0) submit(previous);
        acknowledge();
        return;
      }
      distribute(cuts);
      long time = cuts.get(0).upper() - 1;
      if (time <= previous) continue;
      each(
          l -> {
            for (var input : l.pending)
              if (input.diff() < 0) {
                if (!cursor.decoders.get(input.name()).source().deletes)
                  throw new IllegalStateException(
                      "Retraction on " + input.name() + " without withDeletes()");
                input.row().setKind(RowKind.DELETE);
              }
            l.pending.sort(Input.ORDER);
          });
      while (previous < time) {
        long at = boundary(previous, time);
        step(Progress.complete(at));
        for (var lane : lanes) rows = Math.addExact(rows, lane.processed);
        previous = at;
        steps++;
        long bytes = lanes.stream().mapToLong(l -> l.bytes).sum();
        if (steps >= 64
            || rows >= GROUP_ROWS
            || bytes >= 8L * 1024 * 1024
            || (at == time && !cursor.ready())) {
          submit(at);
          steps = 0;
          rows = 0;
        }
      }
    }
  }

  // Find a common boundary without merging the records onto the coordinator.
  private long boundary(long previous, long time) {
    long n = lanes.stream().mapToLong(l -> l.pending.size() - l.start).sum();
    if (n <= GROUP_ROWS) return time;
    long low = previous + 1, high = time;
    while (low < high) {
      long mid = low + (high - low) / 2;
      long count = 0;
      for (var lane : lanes) count += lane.end(mid) - lane.start;
      if (count < GROUP_ROWS) low = mid + 1;
      else high = mid;
    }
    long next = time;
    for (var lane : lanes) {
      int end = lane.end(previous);
      if (end < lane.pending.size()) next = Math.min(next, lane.pending.get(end).time());
    }
    low = Math.max(low, next);
    for (var lane : lanes) if (lane.end(low) < lane.pending.size()) return low;
    return time;
  }

  private void drainSources() throws Exception {
    each(
        l -> {
          for (int id : l.inputs.keySet()) l.drain(id);
        });
  }

  private void step(Progress position) throws Exception {
    long time = position.commit();
    boolean split = position.total() > position.size();
    each(l -> l.process(time));
    drainSources();
    if (split) {
      each(l -> l.hold(true));
      runStages(time, false, position.partial());
      if (!position.partial()) each(l -> l.hold(false));
    }
    if (!position.partial()) {
      each(l -> l.tick(position.clock()));
      runStages(time, true, true);
    }
    each(l -> l.save(time));
    var next = new StateRows();
    next.put("", options.job, position.bytes());
    for (var lane : lanes) next.collect(lane.metadata, lane.index);
    for (var node : plan.order)
      if (node.getTransformationUID() != null)
        state.retire(node.getTransformationUID(), node.getParallelism(), next);
    queries.saveIds(next);
    var changes = new ArrayList<Host.Event>();
    state.update(next, changes);
    lanes.get(0).metadata(changes, time);
  }

  private void runStages(long time, boolean tick, boolean prepare) throws Exception {
    for (var node : plan.order) {
      int id = node.getId();
      if (plan.sources.containsKey(id)) continue;
      each(
          l -> {
            l.drain(id);
            l.run(id, time, tick, prepare);
          });
    }
  }

  private void submit(long time) throws Exception {
    acknowledge();
    if (expired != null) throw expired;
    if (async != null) async.check();
    var after = last;
    submitted = new Host.Position(time, UUID.randomUUID().toString());
    var frames = lanes.stream().map(l -> l.submit(after.at(), time)).toList();
    var body = new CommitBody(after, submitted, holder, frames);
    flight =
        CompletableFuture.supplyAsync(
            () -> {
              try {
                try {
                  return host.commit(body);
                } catch (HttpHost.Retry retry) {
                  if (body.attempt().equals(host.status())) return body.attempt().at();
                  throw retry;
                }
              } catch (Exception e) {
                if (async != null) async.failure.complete(e);
                throw new CompletionException(e);
              }
            },
            writer);
  }

  private void acknowledge() throws Exception {
    if (flight == null) return;
    if (async != null) {
      CompletableFuture.anyOf(flight, async.failure).handle((v, e) -> null).get();
      if (!flight.isDone()) async.check();
    }
    long committed = result(flight);
    if (committed != submitted.at())
      throw new IllegalStateException(
          "Expected commit at " + submitted.at() + " but got " + committed);
    flight = null;
    last = submitted;
    queries.at = committed;
    each(l -> l.committed(committed));
  }

  public void close() throws Exception {
    // Normal completion acknowledges every submission. On failure the next attempt
    // reads the durable position, even if the interrupted request reached the log.
    if (async != null) async.close();
    renewal.shutdownNow();
    writer.shutdownNow();
    try {
      each(Lane::close);
    } finally {
      queries.close();
      var threads = new ArrayList<ExecutorService>(List.of(renewal, writer));
      for (var lane : lanes) threads.add(lane.thread);
      ExecutorUtils.gracefulShutdown(5, TimeUnit.SECONDS, threads.toArray(ExecutorService[]::new));
    }
  }
}

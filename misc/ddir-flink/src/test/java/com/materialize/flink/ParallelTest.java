// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file at the root of this repository.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

package com.materialize.flink;

import static com.materialize.flink.WorkerTest.*;
import static org.junit.Assert.*;

import java.io.IOException;
import java.util.*;
import java.util.concurrent.*;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.types.Row;
import org.junit.Test;

public class ParallelTest {
  static final MzSink RESULTS =
      new MzSink(
          "results",
          new Column("kind", "text"),
          new Column("k", "text"),
          new Column("n", "bigint"));

  static List<Tuple3<String, Long, Long>> values() {
    var rows = new ArrayList<Tuple3<String, Long, Long>>();
    for (long i = 0; i < 512; i++) rows.add(Tuple3.of(i < 384 ? "hot" : "k" + (i % 16), i, 1000L));
    for (long i = 0; i < 32; i++) rows.add(Tuple3.of("", i, Long.MAX_VALUE));
    return rows;
  }

  static DataStream<Row> pipeline(DataStream<Tuple3<String, Long, Long>> input) {
    var keyed = Comparison.pipeline(input);
    var markers =
        input
            .filter(v -> v.f2 == Long.MAX_VALUE)
            .broadcast()
            .map(
                new RichMapFunction<Tuple3<String, Long, Long>, Row>() {
                  public Row map(Tuple3<String, Long, Long> value) {
                    return Row.of(
                        "marker",
                        "" + getRuntimeContext().getTaskInfo().getIndexOfThisSubtask(),
                        value.f1);
                  }
                },
                keyed.getType());
    return keyed
        .union(markers)
        .rebalance()
        .map(r -> r, keyed.getType())
        .uid("collect")
        .setParallelism(1);
  }

  static List<String> run(int p) throws Exception {
    var env = environment();
    env.setParallelism(p);
    pipeline(
            WindowSums.source("events").stream(env)
                .map(
                    r ->
                        Tuple3.of(
                            (String) r.getField(1), (Long) r.getField(0), (Long) r.getField(3)),
                    Comparison.T))
        .sinkTo(RESULTS);
    var host = new FakeHost();
    host.empty(1);
    host.cuts.add(
        new FakeHost.Batch(
            3L,
            Map.of(
                "events",
                values().stream().map(v -> FakeHost.change(v.f1, v.f0, 1, v.f2, 2, 1)).toList())));
    Worker.run(new Plan(env.getStreamGraph()), OPTIONS, host);
    return host.values(RESULTS).stream().sorted().toList();
  }

  @Test
  public void skewedWindowsTimersUnionBroadcast() throws Exception {
    for (int p : List.of(1, 2, 4)) {
      var expected = new ArrayList<String>();
      for (int i = 0; i < p; i++)
        for (long id = 0; id < 32; id++) expected.add(Row.of("marker", "" + i, id).toString());
      var totals = new HashMap<String, Long>();
      var counts = new HashMap<String, Long>();
      for (var row : values())
        if (!row.f0.isEmpty()) {
          totals.merge(row.f0, row.f1, Long::sum);
          counts.merge(row.f0, 1L, Long::sum);
        }
      totals.forEach(
          (k, sum) -> {
            expected.add(Row.of("tumble", k, sum).toString());
            expected.add(Row.of("session", k, sum).toString());
            expected.add(Row.of("gap", k, sum * 1000 + counts.get(k)).toString());
          });
      Collections.sort(expected);
      assertEquals(expected, run(p));
    }
  }

  @Test
  public void crashesAcrossSnapshotAndKeyGroupMoves() throws Exception {
    var plans = new ArrayList<Plan>();
    for (int p : List.of(4, 1, 2)) plans.add(Runner.capture(WindowSums.class.getName(), "" + p));
    var host = new FakeHost();
    host.partSize = 17;
    host.limit = 1;
    for (int cut = 0; cut < 6; cut++) {
      var rows = new ArrayList<FakeHost.Change>();
      long time = 1000L * (cut + 1);
      for (int i = 0; i < 96; i++)
        rows.add(
            FakeHost.change(
                i + (cut == 0 ? 0 : (cut - 1) * 96),
                "k" + i % 12,
                1,
                cut == 5 ? 9000 : 1000,
                time,
                1));
      host.cuts.add(new FakeHost.Batch(time + 1, Map.of("events", rows)));
    }
    host.empty(7000);
    var random = new Random(22);
    int restarts = 0;
    while (host.last < 7000) {
      assertTrue(restarts < 60);
      var plan = plans.get(restarts % plans.size());
      host.failure =
          restarts++ == 0 ? FakeHost.Failure.AFTER : FakeHost.Failure.values()[random.nextInt(3)];
      try {
        Worker.run(plan, CacheTest.ZERO, host, 16);
      } catch (FakeHost.Crash expected) {
        assertNotEquals(FakeHost.Failure.NONE, host.failure);
      }
    }
    assertEquals(new Host.Layout(4, List.of(1)), host.layouts.get(1));
    assertTrue(host.layouts.contains(new Host.Layout(1, List.of(1))));
    var sinks = new HashMap<String, MzSink>();
    plans.get(0).sinks.values().forEach(s -> sinks.put(s.name, s));
    var running = new HashMap<String, List<Long>>();
    for (var event : host.output)
      if (event.input().equals("running")) {
        var row = Ddir.row(event.key(), sinks.get("running").columns, null);
        running
            .computeIfAbsent((String) row.getField(0), k -> new ArrayList<>())
            .add((Long) row.getField(2));
      }
    var windows = host.values(sinks.get("window_sums"));
    assertEquals(12, windows.size());
    for (int i = 0; i < 12; i++) {
      assertEquals(
          java.util.stream.LongStream.rangeClosed(1, 40).boxed().toList(), running.get("k" + i));
      assertTrue(windows.contains(Row.of("k" + i, 5000L, 32L).toString()));
    }
  }

  static Plan simple(int p) {
    var env = environment();
    env.setParallelism(p);
    WindowSums.source("events").stream(env).map(row -> Row.of(row.getField(0)), ONE).sinkTo(OUT);
    return new Plan(env.getStreamGraph());
  }

  @Test
  public void slowFrameHoldsCommit() throws Exception {
    var fast = new CountDownLatch(1);
    var slow = new CountDownLatch(1);
    var release = new CountDownLatch(1);
    var host =
        new FakeHost() {
          Cut decode(int index, byte[] bytes, Map<String, Input.Decoder> decoders)
              throws Exception {
            if (index == 1) {
              slow.countDown();
              assertTrue(release.await(10, TimeUnit.SECONDS));
            }
            var result = super.decode(index, bytes, decoders);
            if (index == 0) fast.countDown();
            return result;
          }
        };
    host.add(10, 1, 2);
    var plan = simple(2);
    var runner = Executors.newSingleThreadExecutor();
    try {
      var done =
          runner.submit(
              () -> {
                Worker.run(plan, OPTIONS, host);
                return null;
              });
      try {
        assertTrue(slow.await(5, TimeUnit.SECONDS));
        assertTrue(fast.await(5, TimeUnit.SECONDS));
        assertEquals(0, host.status().at());
      } finally {
        release.countDown();
      }
      done.get(10, TimeUnit.SECONDS);
      assertEquals(10, host.last);
      assertEquals(List.of("+I[1]"), host.values(OUT));
    } finally {
      runner.shutdownNow();
    }
  }

  @Test
  public void uncertainCommitRequiresMatchingId() throws Exception {
    for (boolean mine : List.of(true, false)) {
      var host =
          new FakeHost() {
            public long commit(CommitBody body) throws Exception {
              super.commit(body);
              throw new HttpHost.Retry(new IOException("lost response"));
            }

            public Position status() {
              var saved = super.status();
              return saved.at() == 0 || mine ? saved : new Position(saved.at(), "other");
            }
          };
      host.add(1, 1, 1);
      host.add(2, 2, 2);
      var plan = simple(2);
      if (mine) Worker.run(plan, OPTIONS, host);
      else assertThrows(HttpHost.Retry.class, () -> Worker.run(plan, OPTIONS, host));
      assertEquals(mine ? 2 : 1, host.attempts.size());
    }
  }

  @Test
  public void newOnlyRecoversBeforeFirstInput() throws Exception {
    var plan = simple(1);
    var options = new Worker.Options("public", "job", false, false);
    for (long now : List.of(90L, 110L)) {
      long start = Math.max(101, now);
      var host =
          new FakeHost() {
            boolean first = true;

            public long now() {
              return first ? now : start + 10;
            }

            public long commit(CommitBody body) throws Exception {
              long at = super.commit(body);
              if (first) throw new HttpHost.Retry(new IOException("lost response"));
              return at;
            }

            public Cursor follow(Collection<MzSource> sources, Long from, Long at, Layout layout) {
              if (first) {
                first = false;
                throw new Crash();
              }
              return super.follow(sources, from, at, layout);
            }
          };
      host.last = 100;
      host.add(start + 1, 7, 1);
      assertThrows(FakeHost.Crash.class, () -> Worker.run(plan, options, host));
      assertEquals(start, host.last);
      Worker.run(plan, options, host);
      assertEquals(List.of("+I[7]"), host.values(OUT));
    }
  }

  @Test
  public void failedCommitInterruptsLaterFrame() throws Exception {
    var firstFrame = new CountDownLatch(1);
    var host =
        new FakeHost() {
          public long commit(CommitBody body) throws Exception {
            if (body.attempt().at() != 2) return super.commit(body);
            assertTrue(firstFrame.await(5, TimeUnit.SECONDS));
            throw new Crash();
          }

          public Cursor follow(Collection<MzSource> sources, Long from, Long at, Layout layout) {
            return new Cursor(Map.of()) {
              int frame;

              public void awaitInputOr(CompletableFuture<?> commit) throws Exception {
                if (frame == 5) super.awaitInputOr(commit);
              }

              public Frame next() throws Exception {
                // Two frames per cut. Only the first frame of the third cut arrives.
                if (frame == 5) return new CompletableFuture<Frame>().get(2, TimeUnit.SECONDS);
                long upper = 2 + frame++ / 2;
                if (frame == 5) firstFrame.countDown();
                return () -> new Cut(upper, Map.of());
              }

              public void close() {}
            };
          }
        };
    var plan = simple(2);
    assertThrows(FakeHost.Crash.class, () -> Worker.run(plan, OPTIONS, host));
    assertEquals(1, host.last);
  }

  @Test
  public void failedStepInterruptsUnresolvedCommit() throws Exception {
    var resolving = new CountDownLatch(1);
    var interrupted = new CountDownLatch(1);
    var host =
        new FakeHost() {
          volatile boolean lost;

          public long commit(CommitBody body) throws Exception {
            if (body.attempt().at() != 2) return super.commit(body);
            lost = true;
            throw new HttpHost.Retry(new IOException("lost response"));
          }

          public Position status() {
            if (lost) {
              resolving.countDown();
              try {
                interrupted.await(3, TimeUnit.SECONDS);
              } catch (InterruptedException e) {
                interrupted.countDown();
              }
            }
            return super.status();
          }

          Cut decode(int index, byte[] bytes, Map<String, Input.Decoder> decoders)
              throws Exception {
            var cut = super.decode(index, bytes, decoders);
            if (cut.upper() == 4) {
              assertTrue(resolving.await(5, TimeUnit.SECONDS));
              throw new Crash();
            }
            return cut;
          }
        };
    host.pipeline = true;
    host.empty(1);
    host.add(2, 2, 2);
    host.add(3, 3, 3);
    var plan = simple(1);
    assertThrows(FakeHost.Crash.class, () -> Worker.run(plan, OPTIONS, host));
    assertTrue("writer still polling status", interrupted.await(1, TimeUnit.SECONDS));
  }

  private Plan narrowSource(int otherWidth) {
    var env = environment();
    WindowSums.source("events").stream(env)
        .union(WindowSums.source("other").stream(env).setParallelism(otherWidth))
        .map(r -> Row.of(r.getField(3)), ONE)
        .uid("both")
        .sinkTo(OUT);
    return new Plan(env.getStreamGraph());
  }

  @Test
  public void orderedSnapshotAcrossFramesAndRescale() throws Exception {
    var host = new FakeHost();
    host.partSize = 2;
    var changes = new ArrayList<FakeHost.Change>();
    var expected = new ArrayList<String>();
    for (long i = 0; i < 24; i++) {
      changes.add(FakeHost.change(i, "a", 1, i, 100, i == 4 ? 3 : 1));
      expected.addAll(Collections.nCopies(i == 4 ? 3 : 1, Row.of(i).toString()));
    }
    host.cuts.add(new FakeHost.Batch(101L, Map.of("events", changes)));
    host.failure = FakeHost.Failure.AFTER;
    var plan = narrowSource(4);
    assertThrows(FakeHost.Crash.class, () -> Worker.run(plan, OPTIONS, host, 5));
    host.failure = FakeHost.Failure.NONE;
    Worker.run(narrowSource(2), OPTIONS, host, 5);
    assertEquals(expected, host.values(OUT));
  }

  @Test
  public void narrowerResumeMergesRemainingFrames() throws Exception {
    var host = new FakeHost();
    var changes = new ArrayList<FakeHost.Change>();
    var remaining = new ArrayList<String>();
    for (long i = 0; i < 32; i++) {
      changes.add(FakeHost.change(i, "a", 1, i, 100, 1));
      remaining.add(Row.of(i).toString());
    }
    host.cuts.add(new FakeHost.Batch(101L, Map.of("events", changes)));
    host.failure = FakeHost.Failure.AFTER;
    var initial = simple(4);
    assertThrows(FakeHost.Crash.class, () -> Worker.run(initial, OPTIONS, host, 5));
    for (var row : host.values(OUT)) assertTrue(remaining.remove(row));
    assertEquals(27, remaining.size());
    host.failure = FakeHost.Failure.NONE;
    Worker.run(simple(1), OPTIONS, host, 5);
    assertEquals(remaining, host.values(OUT).stream().skip(5).toList());
  }

  private Plan mixed(int p, int max, boolean scan) {
    var env = environment();
    env.setParallelism(2);
    var rules = WindowSums.source("rules").stream(env).setParallelism(1).broadcast(RULES);
    var events = WindowSums.source("events").stream(env);
    var out =
        scan
            ? events
                .keyBy(r -> (Long) r.getField(0), Types.LONG)
                .connect(rules)
                .process(new CacheTest.Apply(), ONE)
            : events
                .keyBy(r -> (String) r.getField(1), Types.STRING)
                .connect(rules)
                .process(new Rules(), ONE);
    out.uid("rules").setParallelism(p).setMaxParallelism(max).sinkTo(OUT).setParallelism(1);
    return new Plan(env.getStreamGraph());
  }

  @Test
  public void broadcastStateAndScansFollowNewOwners() throws Exception {
    for (boolean scan : List.of(true, false)) {
      var host = new FakeHost();
      var rows = new ArrayList<FakeHost.Change>();
      var rules = new ArrayList<FakeHost.Change>();
      var expected = new ArrayList<String>();
      for (int i = 0; i < 100; i++) {
        rows.add(FakeHost.change(i, "k" + i, 1, 1, 1, 1));
        rules.add(FakeHost.change(i + 100, "k" + i, 1, 1, 2, 1));
        expected.add(Row.of(i + 100L).toString());
      }
      if (scan) host.cuts.add(new FakeHost.Batch(2L, Map.of("events", rows)));
      else host.empty(1);
      Worker.run(mixed(2, 17, scan), CacheTest.ZERO, host);
      host.cuts.add(new FakeHost.Batch(3L, Map.of("rules", scan ? rules.subList(0, 1) : rules)));
      Worker.run(mixed(4, 17, scan), CacheTest.ZERO, host);
      host.cuts.add(
          new FakeHost.Batch(
              4L,
              Map.of(
                  "events",
                  rows.stream().map(row -> new FakeHost.Change(row.key(), 3, 1)).toList())));
      assertThrows(
          IllegalStateException.class, () -> Worker.run(mixed(3, 18, scan), CacheTest.ZERO, host));
      Worker.run(mixed(3, 17, scan), CacheTest.ZERO, host);
      assertEquals(
          expected.stream().sorted().toList(), host.values(OUT).stream().sorted().toList());
    }
  }

  @Test
  public void concurrentReadsByKeyGroup() throws Exception {
    var env = environment();
    env.setParallelism(4);
    WindowSums.source("events").stream(env)
        .keyBy(r -> (Long) r.getField(0), Types.LONG)
        .flatMap(new CacheTest.Count(), ONE)
        .uid("counts")
        .setMaxParallelism(17)
        .sinkTo(OUT);
    var plan = new Plan(env.getStreamGraph());
    var readers = new CountDownLatch(4);
    var host =
        new FakeHost() {
          public List<Queries.Row> query(Query q) throws HttpHost.Retry {
            if (q.program().equals(Queries.PREFETCH)) {
              readers.countDown();
              try {
                assertTrue(readers.await(5, TimeUnit.SECONDS));
              } catch (InterruptedException e) {
                throw new AssertionError(e);
              }
            }
            return super.query(q);
          }
        };
    for (int t = 1; t <= 2; t++) {
      var rows = new ArrayList<FakeHost.Change>();
      for (int i = 0; i < 200; i++) rows.add(FakeHost.change(i, "x", 1, 1, t, 1));
      host.cuts.add(new FakeHost.Batch(t + 1L, Map.of("events", rows)));
      Worker.run(plan, CacheTest.ZERO, host);
    }
    assertEquals(0, readers.getCount());
    assertEquals(Collections.nCopies(200, "+I[1]"), host.values(OUT));
  }

  @Test
  public void watermarkWaitsForEveryProducerAcrossRestarts() throws Exception {
    var env = environment();
    env.setParallelism(2);
    timed(env, "events")
        .keyBy(r -> 1, Types.INT)
        .process(new ReadMark(), ONE)
        .uid("read")
        .sinkTo(OUT);
    var plan = new Plan(env.getStreamGraph());
    var source = WindowSums.source("events");
    long[] ids = {-1, -1};
    for (long i = 0; i < 32; i++)
      ids[
              FakeHost.frame(
                  FakeHost.change(i, "a", 2, 1, 1, 1), source, new Host.Layout(2, List.of(1)), 0)] =
          i;
    var host = new FakeHost();
    host.add(1, ids[0], 10);
    host.add(2, ids[0], 20);
    host.add(3, ids[1], 5);
    host.add(4, ids[0], 30);
    host.add(5, ids[1], 40);
    host.add(6, ids[0], 31);
    host.restart(plan, false);
    String initial = Row.of(Long.MIN_VALUE).toString();
    assertEquals(List.of(initial, initial, initial, "+I[5]", "+I[5]", "+I[30]"), host.values(OUT));
  }

  @Test
  public void incompleteOrMismatchedFramesNeverCommit() throws Exception {
    for (boolean truncated : List.of(true, false)) {
      var host =
          new FakeHost() {
            public Cursor follow(Collection<MzSource> sources, Long from, Long at, Layout layout) {
              return new Cursor(Map.of()) {
                int i;

                public Frame next() {
                  if (i++ == 0) return () -> new Cut(2L, Map.of());
                  return truncated ? null : () -> new Cut(3L, Map.of());
                }

                public void close() {}
              };
            }
          };
      var plan = simple(2);
      if (truncated) assertThrows(HttpHost.Retry.class, () -> Worker.run(plan, OPTIONS, host));
      else assertThrows(IllegalStateException.class, () -> Worker.run(plan, OPTIONS, host));
      assertEquals(0, host.commits);
    }
  }

  @Test
  public void snapshotRetainsPrefixAndFrameCountUntilLiveInput() throws Exception {
    var host = new FakeHost();
    var rows = new ArrayList<FakeHost.Change>();
    for (int i = 0; i < 40; i++) rows.add(FakeHost.change(i, "a", 1, i, 100, 1));
    host.cuts.add(new FakeHost.Batch(101L, Map.of("events", rows)));
    host.add(200, 40, 40);
    host.failure = FakeHost.Failure.AFTER;
    var original = environment();
    original.setParallelism(4);
    WindowSums.source("other").by(2).stream(original)
        .union(WindowSums.source("events").stream(original))
        .map(r -> Row.of(r.getField(0)), ONE)
        .uid("both")
        .sinkTo(OUT);
    var initial = new Plan(original.getStreamGraph());
    assertThrows(FakeHost.Crash.class, () -> Worker.run(initial, OPTIONS, host, 7));
    var env = environment();
    env.setParallelism(2);
    WindowSums.source("other").stream(env)
        .union(WindowSums.source("events").by(2).stream(env))
        .map(r -> Row.of(r.getField(0)), ONE)
        .uid("both")
        .sinkTo(OUT);
    host.failure = FakeHost.Failure.NONE;
    Worker.run(new Plan(env.getStreamGraph()), OPTIONS, host, 7);
    assertEquals(
        List.of(
            new Host.Layout(4, List.of(1, 2)),
            new Host.Layout(4, List.of(1, 2)),
            new Host.Layout(2, List.of(2, 1))),
        host.layouts);
    assertEquals(
        java.util.stream.LongStream.rangeClosed(0, 40)
            .mapToObj(i -> Row.of(i).toString())
            .sorted()
            .toList(),
        host.values(OUT).stream().sorted().toList());
  }
}

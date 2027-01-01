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

import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.*;
import org.apache.flink.api.common.state.*;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.functions.co.KeyedBroadcastProcessFunction;
import org.apache.flink.streaming.api.windowing.assigners.EventTimeSessionWindows;
import org.apache.flink.types.Row;
import org.apache.flink.util.Collector;
import org.junit.Test;

public class CacheTest {
  static final Worker.Options ZERO = new Worker.Options("public", "job", true, false, 0);

  static class Count extends RichFlatMapFunction<Row, Row> {
    transient ValueState<Long> count;

    public void open(OpenContext context) {
      count = getRuntimeContext().getState(new ValueStateDescriptor<>("count", Types.LONG));
    }

    public void flatMap(Row row, Collector<Row> out) throws Exception {
      Long old = count.value();
      if (old != null) out.collect(Row.of(old));
      count.update(old == null ? 1 : old + 1);
    }
  }

  private static final CountDownLatch firstSlice = new CountDownLatch(1);

  @Test
  public void firstSliceReadsWhileUpstreamIsRunning() throws Exception {
    var env = environment();
    WindowSums.source("events").stream(env)
        .filter(
            row -> {
              if ((long) row.getField(3) == 33000)
                assertTrue(firstSlice.await(5, TimeUnit.SECONDS));
              return true;
            })
        .keyBy(r -> (Long) r.getField(0), Types.LONG)
        .flatMap(new Count(), ONE)
        .uid("count")
        .sinkTo(OUT);
    var plan = new Plan(env.getStreamGraph());
    var host =
        new FakeHost() {
          public List<Found> query(Query q) throws HttpHost.Retry {
            if (q.program().equals(Queries.PREFETCH)) firstSlice.countDown();
            return super.query(q);
          }
        };
    host.add(1, 0, 0);
    Worker.run(plan, ZERO, host);
    var changes = new ArrayList<Host.Change>();
    for (int i = 0; i <= 33000; i++)
      changes.add(new Host.Change("tuple(" + i + ",list(97),1," + i + ")", "tuple()", 2, 1));
    host.cuts.add(new Host.Cut(3L, Map.of("events", changes)));
    Worker.run(plan, ZERO, host);
    assertEquals(List.of("+I[1]"), host.values(OUT));
    assertEquals(33001, host.keys);
  }

  @Test
  public void oneKeyAfterHundredThousand() throws Exception {
    var env = environment();
    WindowSums.source("events").stream(env)
        .keyBy(r -> (Long) r.getField(0), Types.LONG)
        .flatMap(new Count(), ONE)
        .uid("count")
        .sinkTo(OUT);
    var plan = new Plan(env.getStreamGraph());
    var host = new FakeHost();
    var changes = new ArrayList<Host.Change>();
    for (int i = 0; i < 100000; i++)
      changes.add(new Host.Change("tuple(" + i + ",list(97),1,1)", "tuple()", 1, 1));
    host.cuts.add(new Host.Cut(2L, Map.of("events", changes)));
    Worker.run(plan, ZERO, host);
    assertEquals(1, host.queries);
    assertEquals(100000, host.writes);
    host.resetCounts();
    Worker.run(plan, ZERO, host);
    assertEquals(1, host.queries);
    assertEquals(0, host.keyedRows);
    int metadata = host.rows;
    host.resetCounts();
    host.add(3, 99999, 1);
    Worker.run(plan, ZERO, host);
    assertEquals(2, host.queries);
    assertEquals(1, host.keys);
    assertEquals(1, host.keyedRows);
    assertEquals(metadata + 1, host.rows);
    assertEquals(2, host.writes);
    assertEquals(List.of("+I[1]"), host.values(OUT));
  }

  static class LargeMap extends RichMapFunction<Row, Row> {
    transient MapState<Long, Long> map;

    public void open(OpenContext context) {
      map = getRuntimeContext().getMapState(new MapStateDescriptor<>("m", Types.LONG, Types.LONG));
    }

    public Row map(Row row) throws Exception {
      switch (((Long) row.getField(0)).intValue()) {
        case 1 -> {
          for (long i = 0; i < 300; i++) map.put(i, i);
        }
        case 2 -> {
          assertEquals(Long.valueOf(299), map.get(299L));
          map.put(299L, null);
          map.remove(298L);
          assertFalse(map.isEmpty());
          map.put(400L, 1L);
          map.remove(400L);
        }
        case 3 -> {
          assertTrue(map.contains(299L));
          assertNull(map.get(299L));
          assertFalse(map.contains(298L));
          assertFalse(map.contains(400L));
          map.remove(297L);
          map.put(298L, 42L);
          long n = 0;
          var it = map.iterator();
          while (it.hasNext()) {
            var e = it.next();
            assertNotEquals(Long.valueOf(297), e.getKey());
            if (e.getKey() == 298) assertEquals(Long.valueOf(42), e.getValue());
            if (e.getKey() == 299) e.setValue(7L);
            if (e.getKey() == 0) it.remove();
            n++;
          }
          assertEquals(299, n);
        }
        case 4 -> {
          assertFalse(map.contains(0L));
          assertEquals(Long.valueOf(7), map.get(299L));
          map.clear();
          assertTrue(map.isEmpty());
          map.put(1L, null);
        }
        case 5 -> {
          assertTrue(map.contains(1L));
          map.remove(1L);
          assertTrue(map.isEmpty());
        }
        case 6 -> assertTrue(map.isEmpty());
      }
      return Row.of(row.getField(0));
    }
  }

  @Test
  public void largeMapAcrossRestarts() throws Exception {
    var env = environment();
    WindowSums.source("events").stream(env)
        .keyBy(r -> 1, Types.INT)
        .map(new LargeMap(), ONE)
        .uid("large")
        .sinkTo(OUT);
    var plan = new Plan(env.getStreamGraph());
    var host = new FakeHost();
    for (int i = 1; i <= 6; i++) {
      host.add(i, i, i);
      host.resetCounts();
      Worker.run(plan, ZERO, host);
      if (i == 2) {
        assertEquals(259, host.keyedRows);
        assertEquals(3, host.writes);
        assertFalse(host.calls.containsKey(Queries.KEY));
      }
      if (i == 3 || i == 4) assertEquals(Integer.valueOf(1), host.calls.get(Queries.KEY));
      if (i == 6) assertEquals(0, host.keyedRows);
    }
  }

  @Test
  public void bridgingSession() throws Exception {
    var env = environment();
    WindowSums.source("events").stream(env)
        .assignTimestampsAndWatermarks(
            WatermarkStrategy.<Row>forBoundedOutOfOrderness(Duration.ofSeconds(1))
                .withTimestampAssigner((r, t) -> (long) r.getField(3)))
        .uid("wm")
        .map(r -> Row.of(r.getField(0)), ONE)
        .keyBy(r -> 1, Types.INT)
        .window(EventTimeSessionWindows.withGap(Duration.ofMillis(100)))
        .reduce((a, b) -> Row.of((long) a.getField(0) + (long) b.getField(0)))
        .uid("session")
        .sinkTo(OUT);
    var host = new FakeHost();
    host.add(1000, 1, 100);
    host.add(2000, 2, 280);
    host.add(3000, 4, 190);
    host.add(4000, 8, 2000);
    host.empty(5000);
    host.restart(new Plan(env.getStreamGraph()), true, ZERO);
    assertEquals(List.of("+I[7]"), host.values(OUT));
  }

  static class Apply extends KeyedBroadcastProcessFunction<Long, Row, Row, Row> {
    final ValueStateDescriptor<Long> desc = new ValueStateDescriptor<>("v", Types.LONG);

    public void processElement(Row row, ReadOnlyContext ctx, Collector<Row> out) throws Exception {
      var v = getRuntimeContext().getState(desc);
      if (v.value() != null) out.collect(Row.of(v.value()));
      if ((long) row.getField(3) == 0) v.clear();
      else v.update(ctx.getCurrentKey());
    }

    public void processBroadcastElement(Row row, Context ctx, Collector<Row> out) throws Exception {
      ctx.applyToKeyedState(desc, (key, v) -> v.update(v.value() + 100));
    }
  }

  @Test
  public void applyIncludesNewKeysAndExcludesClearedKeys() throws Exception {
    var env = environment();
    var rules = WindowSums.source("rules").stream(env).broadcast(RULES);
    WindowSums.source("events").stream(env)
        .keyBy(r -> (Long) r.getField(0), Types.LONG)
        .connect(rules)
        .process(new Apply(), ONE)
        .uid("apply")
        .sinkTo(OUT);
    var host = new FakeHost();
    host.add(1, 1, 1);
    host.add(2, 2, 1);
    host.cuts.add(
        new Host.Cut(
            4L,
            Map.of(
                "events",
                    List.of(
                        new Host.Change("tuple(1,list(97),2,0)", "tuple()", 3, 1),
                        new Host.Change("tuple(3,list(97),2,1)", "tuple()", 3, 1)),
                "rules", List.of(new Host.Change("tuple(0,list(97),2,1)", "tuple()", 3, 1)))));
    host.add(4, 1, 1);
    host.add(5, 2, 1);
    host.add(6, 3, 1);
    var plan = new Plan(env.getStreamGraph());
    host.restart(plan, false, ZERO);
    var pipeline = new FakeHost();
    pipeline.cuts.addAll(host.cuts);
    pipeline.pipeline = true;
    Worker.run(plan, ZERO, pipeline);
    assertEquals(host.output, pipeline.output);
    assertEquals(Integer.valueOf(1), pipeline.calls.get(Queries.SCAN));
    assertEquals(List.of("+I[1]", "+I[102]", "+I[103]"), host.values(OUT));
    assertEquals(Integer.valueOf(1), host.calls.get(Queries.SCAN));
  }

  static class Deadlines
      extends org.apache.flink.streaming.api.functions.KeyedProcessFunction<Long, Row, Row> {
    transient ValueState<Long> stored;

    public void open(OpenContext context) {
      stored = getRuntimeContext().getState(new ValueStateDescriptor<>("value", Types.LONG));
    }

    public void processElement(Row row, Context ctx, Collector<Row> out) throws Exception {
      long id = ctx.getCurrentKey();
      stored.update(id);
      long deadline = id < 10 ? 200 : 400;
      ctx.timerService().registerProcessingTimeTimer(deadline);
      ctx.timerService().registerProcessingTimeTimer(deadline);
      if (id == 8) ctx.timerService().deleteProcessingTimeTimer(deadline);
    }

    public void onTimer(long time, OnTimerContext ctx, Collector<Row> out) throws Exception {
      out.collect(Row.of(stored.value()));
      stored.clear();
    }
  }

  @Test
  public void prefetchDueTimersTogether() throws Exception {
    var env = environment();
    WindowSums.source("events").stream(env)
        .keyBy(r -> (Long) r.getField(0), Types.LONG)
        .process(new Deadlines(), ONE)
        .uid("deadlines")
        .sinkTo(OUT);
    var plan = new Plan(env.getStreamGraph());
    var host = new FakeHost();
    var changes = new ArrayList<Host.Change>();
    for (int i = 0; i < 50; i++)
      changes.add(new Host.Change("tuple(" + i + ",list(97),1,1)", "tuple()", 100, 1));
    host.cuts.add(new Host.Cut(101L, Map.of("events", changes)));
    Worker.run(plan, ZERO, host);
    host.resetCounts();
    host.empty(200);
    Worker.run(plan, ZERO, host);
    assertEquals(9, host.keys);
    assertEquals(9, host.keyedRows);
    assertEquals(4, host.queries);
    assertEquals(9, host.output.size());
    host.empty(500);
    Worker.run(plan, ZERO, host);
    assertEquals(49, host.output.size());
    assertFalse(host.values(OUT).contains("+I[8]"));
  }

  @Test
  public void lruByBytesAndNegativeHits() {
    var host = new FakeHost();
    try (var queries = new Queries(host, 0)) {
      var cache = new StateCache(queries, 500);
      var a = new Queries.Key(new Queries.Prefix(1), new Bytes(new byte[] {1}));
      var b = new Queries.Key(new Queries.Prefix(1), new Bytes(new byte[] {2}));
      var c = new Queries.Key(new Queries.Prefix(1), new Bytes(new byte[] {3}));
      cache.prefetch(List.of(a, b));
      cache.prefetch(List.of(a, c));
      cache.prefetch(List.of(b, a, c));
      assertEquals(3, host.keys);
      cache.submitted();
      cache.committed(0);
      cache.prefetch(List.of(a, c));
      assertEquals(3, host.keys);
      cache.prefetch(List.of(b));
      assertEquals(4, host.keys);
    }
  }

  @Test
  public void failedEntryQueryAbortsStep() throws Exception {
    var env = environment();
    WindowSums.source("events").stream(env)
        .keyBy(r -> 1, Types.INT)
        .map(new LargeMap(), ONE)
        .uid("large")
        .sinkTo(OUT);
    var plan = new Plan(env.getStreamGraph());
    var host =
        new FakeHost() {
          boolean fail = true;

          public List<Found> query(Query query) throws HttpHost.Retry {
            if (fail && query.program().equals(Queries.ENTRY)) {
              fail = false;
              throw new HttpHost.Retry(new java.io.IOException("429"));
            }
            return super.query(query);
          }
        };
    host.add(1, 1, 1);
    host.add(2, 2, 2);
    assertThrows(HttpHost.Retry.class, () -> Worker.run(plan, ZERO, host));
    assertEquals(1, host.last);
    Worker.run(plan, ZERO, host);
    assertEquals(List.of("+I[1]", "+I[2]"), host.values(OUT));
  }

  @Test
  public void prefetchSplitsLargeBatches() {
    var concurrent = new CountDownLatch(3);
    var host =
        new FakeHost() {
          public List<Found> query(Query query) throws HttpHost.Retry {
            concurrent.countDown();
            try {
              assertTrue(concurrent.await(5, TimeUnit.SECONDS));
            } catch (InterruptedException e) {
              throw new AssertionError(e);
            }
            return super.query(query);
          }
        };
    try (var queries = new Queries(host, 0)) {
      var cache = new StateCache(queries, 0);
      var keys = new ArrayList<Queries.Key>();
      for (int i = 0; i < 18000; i++)
        keys.add(new Queries.Key(new Queries.Prefix(1), new Bytes(StateRows.number(i))));
      cache.prefetch(keys);
      assertEquals(3, host.queries);
      assertEquals(18000, host.keys);
    }
  }
}

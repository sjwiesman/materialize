// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file at the root of this repository.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

package com.materialize.flink;

import static com.materialize.flink.CepPairs.*;
import static com.materialize.flink.WorkerTest.*;
import static org.apache.flink.cep.configuration.CEPCacheOptions.*;
import static org.apache.flink.cep.nfa.aftermatch.AfterMatchSkipStrategy.*;
import static org.junit.Assert.*;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.state.StateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.common.typeutils.base.LongSerializer;
import org.apache.flink.cep.*;
import org.apache.flink.cep.functions.*;
import org.apache.flink.cep.nfa.aftermatch.AfterMatchSkipStrategy;
import org.apache.flink.cep.nfa.sharedbuffer.*;
import org.apache.flink.cep.pattern.Pattern;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.state.*;
import org.apache.flink.shaded.guava33.com.google.common.cache.Cache;
import org.apache.flink.streaming.api.datastream.*;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.async.AsyncFunction;
import org.apache.flink.types.Row;
import org.apache.flink.util.*;
import org.junit.Test;

public class CepTest {
  static final OutputTag<Row> TIMEOUT =
      new OutputTag<>("timeout", Types.ROW(Types.LONG, Types.LONG));
  static final OutputTag<Row> LATE =
      new OutputTag<>("late", Column.rowType(WindowSums.source("events").columns));
  static final MzSink PAIRS = sink("pairs"), EXPIRED = sink("expired");

  static MzSink sink(String name) {
    return new MzSink(name, new Column("a", "bigint"), new Column("b", "bigint"));
  }

  static class Matches extends PatternProcessFunction<Row, Row>
      implements TimedOutPartialMatchHandler<Row> {
    public void processMatch(Map<String, List<Row>> match, Context ctx, Collector<Row> out) {
      out.collect(Row.of(match.get("a").get(0).getField(0), match.get("b").get(0).getField(0)));
    }

    public void processTimedOutMatch(Map<String, List<Row>> match, Context ctx) {
      ctx.output(TIMEOUT, Row.of(match.get("a").get(0).getField(0), ctx.timestamp()));
    }
  }

  static Pattern<Row, Row> pattern(AfterMatchSkipStrategy skip, boolean negative) {
    var p = Pattern.<Row>begin("a", skip).where(value(1));
    if (negative) p = p.notFollowedBy("x").where(value(3));
    return p.followedByAny("b").where(value(2)).within(Duration.ofMillis(100));
  }

  static SingleOutputStreamOperator<Row> stream(
      DataStream<Row> input, AfterMatchSkipStrategy skip, boolean negative, boolean keyed) {
    if (keyed) input = input.keyBy(r -> (String) r.getField(1), Types.STRING);
    return CEP.pattern(input, pattern(skip, negative), CepPairs::compare)
        .sideOutputLateData(LATE)
        .process(new Matches(), TIMEOUT.getTypeInfo())
        .uid("cep");
  }

  static Plan plan(StreamExecutionEnvironment env, SingleOutputStreamOperator<Row> out) {
    out.sinkTo(PAIRS);
    out.getSideOutput(TIMEOUT).sinkTo(EXPIRED);
    out.getSideOutput(LATE).map(r -> Row.of(r.getField(0)), ONE).uid("late-id").sinkTo(OUT);
    return new Plan(env.getStreamGraph());
  }

  static void slots(StreamExecutionEnvironment env, int n) {
    env.configure(
        new Configuration()
            .set(CEP_SHARED_BUFFER_ENTRY_CACHE_SLOTS, n)
            .set(CEP_SHARED_BUFFER_EVENT_CACHE_SLOTS, n));
  }

  static void add(FakeHost host, long at, Row... rows) {
    var changes = new ArrayList<FakeHost.Change>();
    for (var r : rows)
      changes.add(
          FakeHost.change(
              (long) r.getField(0),
              (String) r.getField(1),
              (long) r.getField(2),
              (long) r.getField(3),
              at,
              1));
    host.cuts.add(new FakeHost.Batch(at + 1, Map.of("events", changes)));
  }

  static Row event(long id, long value, long ts) {
    return Row.of(id, "a", value, ts);
  }

  @Test
  public void restoreMidMatchAndLateOutput() throws Exception {
    for (boolean restart : List.of(false, true))
      for (int n : new int[] {0, 1, 32}) {
        var env = environment();
        slots(env, n);
        var plan = plan(env, stream(timed(env, "events"), noSkip(), false, true));
        assertEquals(
            Integer.valueOf(n),
            plan.graph.getJobConfiguration().get(CEP_SHARED_BUFFER_ENTRY_CACHE_SLOTS));
        var host = new FakeHost();
        add(host, 1000, event(1, 1, 10));
        add(host, 2000, event(2, 1, 20));
        add(host, 3000, event(3, 2, 109));
        add(host, 4000, event(4, 2, 110));
        add(host, 5000, event(5, 2, 110));
        add(host, 6000, event(6, 0, 200));
        if (restart) host.restart(plan, true, CacheTest.ZERO);
        else Worker.run(plan, CacheTest.ZERO, host);
        assertEquals(
            List.of("+I[1, 3]", "+I[2, 3]", "+I[2, 4]"),
            host.values(PAIRS).stream().sorted().toList());
        assertEquals(List.of("+I[5]"), host.values(OUT));
        assertEquals(List.of("+I[1, 110]", "+I[2, 120]"), host.values(EXPIRED));
      }
  }

  @Test
  public void exampleRescalesWhileBufferedAndMatching() throws Exception {
    var host = new FakeHost();
    add(host, 1000, event(1, 1, 1000), event(1, 1, 1000), event(3, 2, 2400));
    add(host, 2000, event(2, 1, 2000));
    add(host, 3000, event(4, 2, 2000), event(5, 2, 6000));
    add(host, 4000, event(6, 0, 8000));
    host.empty(5000);
    for (int p : new int[] {2, 4, 1, 3, 2}) {
      host.limit = 1;
      var plan = Runner.capture(CepPairs.class.getName(), String.valueOf(p));
      Worker.run(plan, CacheTest.ZERO, host);
    }
    var sink = Runner.capture(CepPairs.class.getName()).sinks.values().iterator().next();
    assertEquals(
        List.of(
            "+I[a, 1, 3]",
            "+I[a, 1, 3]",
            "+I[a, 1, 4]",
            "+I[a, 1, 4]",
            "+I[a, 2, 3]",
            "+I[a, 2, 4]",
            "+I[a, 2, 5]"),
        host.values(sink).stream().sorted().toList());
  }

  static class BadEntry extends Matches {
    public void processMatch(Map<String, List<Row>> match, Context ctx, Collector<Row> out) {
      Object operator = FlinkInternals.get(ctx, "this$0");
      Object buffer = FlinkInternals.get(operator, "partialMatches");
      Cache<NodeId, Lockable<SharedBufferNode>> cache = FlinkInternals.get(buffer, "entryCache");
      // Zero slots force a synchronous eviction. Serializing the missing EventId
      // fails inside MapState.put, where Flink catches the exception.
      cache.put(new NodeId(null, "bad"), new Lockable<>(new SharedBufferNode(), 1));
      super.processMatch(match, ctx, out);
    }
  }

  @Test
  public void failedEvictionBlocksCommit() throws Exception {
    var env = environment();
    slots(env, 0);
    var out =
        CEP.pattern(timed(env, "events").keyBy(r -> 1, Types.INT), pattern(noSkip(), false))
            .process(new BadEntry(), TIMEOUT.getTypeInfo())
            .uid("cep");
    var host = new FakeHost();
    add(host, 1000, event(1, 1, 10), event(2, 2, 20));
    var plan = plan(env, out);
    var error = assertThrows(IllegalStateException.class, () -> Worker.run(plan, OPTIONS, host));
    assertEquals("CEP shared buffer state failed", error.getMessage());
    assertTrue(error.getCause() instanceof NullPointerException);
    assertEquals(0, host.commits);
  }

  static class BrokenClose extends Matches {
    public void close() {
      throw new IllegalStateException("close failed");
    }
  }

  @Test
  public void statisticsTimerCancelledOnFailedInitializationAndClose() throws Exception {
    for (boolean init : new boolean[] {true, false}) {
      var env = environment();
      var out =
          CEP.pattern(timed(env, "events").keyBy(r -> 1, Types.INT), pattern(noSkip(), false))
              .process(new BrokenClose(), TIMEOUT.getTypeInfo())
              .uid("cep");
      var plan = plan(env, out);
      var node =
          plan.order.stream()
              .filter(n -> "cep".equals(n.getTransformationUID()))
              .findFirst()
              .orElseThrow();
      var old = new StateRows();
      if (init) {
        // CEP registers this map after creating its shared buffer.
        var wrong =
            new RegisteredKeyValueStateBackendMetaInfo<>(
                StateDescriptor.Type.VALUE,
                "eventQueuesStateName",
                VoidNamespaceSerializer.INSTANCE,
                LongSerializer.INSTANCE);
        old.serializer("cep", "keyed:eventQueuesStateName", wrong.snapshot());
      }
      var task = new LocalTask(plan, new StepClock(0), Optional.empty(), node, 0, null);
      try (var queries = new Queries(new FakeHost(), 0)) {
        var stage =
            new Stage(
                node,
                task,
                new Channels(),
                old,
                new StateCache(queries, 0),
                new Exchange.Channel[] {new Exchange.Channel(0, 0, 1)},
                false);
        if (init) assertThrows(Exception.class, () -> stage.open(old));
        else stage.open(old);
        Object operator = FlinkInternals.get(stage, "operator");
        SharedBuffer<?> buffer = FlinkInternals.get(operator, "partialMatches");
        assertNotNull(buffer);
        try {
          if (init) assertNull(FlinkInternals.get(operator, "elementQueueState"));
          assertEquals(
              "close failed", assertThrows(IllegalStateException.class, stage::close).getMessage());
          Timer timer = FlinkInternals.get(buffer, "cacheStatisticsTimer");
          assertThrows(
              IllegalStateException.class,
              () ->
                  timer.schedule(
                      new TimerTask() {
                        public void run() {}
                      },
                      1));
        } finally {
          buffer.releaseCacheStatisticsTimer();
        }
      } finally {
        task.cleanUp(null);
      }
    }
  }

  @Test
  public void processingTimeUsesTicksAndRestoresDeadlines() throws Exception {
    for (boolean sorted : List.of(false, true)) {
      var env = environment();
      var input = WindowSums.source("events").stream(env).keyBy(r -> 1, Types.INT);
      var p = pattern(noSkip(), false);
      var cep = sorted ? CEP.pattern(input, p, CepPairs::compare) : CEP.pattern(input, p);
      var plan =
          plan(
              env, cep.inProcessingTime().process(new Matches(), TIMEOUT.getTypeInfo()).uid("cep"));
      var host = new FakeHost();
      add(host, 1000, event(1, 1, 1));
      add(host, 1050, event(2, 2, 9000));
      host.empty(1101);
      host.restart(plan, false, CacheTest.ZERO);
      assertEquals(List.of("+I[1, 2]"), host.values(PAIRS));
      assertEquals(List.of("+I[1, 1100]"), host.values(EXPIRED));
    }
  }

  static DataStream<Row> periodic(DataStream<Row> input) {
    return input
        .assignTimestampsAndWatermarks(
            WatermarkStrategy.<Row>forBoundedOutOfOrderness(Duration.ofSeconds(1))
                .withTimestampAssigner((row, t) -> (long) row.getField(3)))
        .uid("time");
  }

  @Test
  public void unkeyedPatternSpansKeys() throws Exception {
    var env = environment();
    env.setParallelism(3);
    var input =
        WindowSums.source("events").stream(env)
            .setParallelism(1)
            .assignTimestampsAndWatermarks(
                WatermarkStrategy.<Row>forGenerator(c -> new Stamp())
                    .withTimestampAssigner((r, t) -> (long) r.getField(3)))
            .setParallelism(1)
            .uid("time");
    var plan = plan(env, stream(input, noSkip(), false, false));
    var host = new FakeHost();
    add(host, 1000, event(1, 1, 10));
    add(host, 2000, Row.of(2L, "b", 2L, 20L));
    host.restart(plan, false);
    assertEquals(List.of("+I[1, 2]"), host.values(PAIRS));
  }

  @Test
  public void matchesMiniCluster() throws Exception {
    var rows =
        List.of(
            event(8, 2, 10),
            event(7, 1, 10),
            event(9, 1, 20),
            event(10, 2, 30),
            event(11, 3, 40),
            event(12, 2, 50),
            Row.of(13L, "b", 2L, 60L),
            event(14, 1, 70),
            event(15, 2, 170),
            event(16, 0, 2000));
    for (var skip : List.of(noSkip(), skipToNext(), skipPastLastEvent())) {
      boolean negative = !skip.isSkipStrategy();
      boolean keyed = !skip.equals(skipToNext());
      var local = StreamExecutionEnvironment.createLocalEnvironment(1);
      local.setParallelism(1);
      var input = local.fromData(rows, LATE.getTypeInfo());
      var out = stream(periodic(input), skip, negative, keyed);
      out.union(out.getSideOutput(TIMEOUT)).sinkTo(new Comparison.Collect());
      Comparison.results.clear();
      local.execute("CEP reference");
      var expected = Comparison.results.stream().sorted().toList();
      assertTrue(expected.toString(), expected.contains("+I[7, 8]"));
      if (negative) assertFalse(expected.contains("+I[9, 12]"));
      assertFalse(expected.contains("+I[14, 15]"));
      assertTrue(expected.contains("+I[14, 170]"));
      for (int n : new int[] {0, 1, 32}) {
        var env = environment();
        slots(env, n);
        var plan =
            plan(
                env,
                stream(periodic(WindowSums.source("events").stream(env)), skip, negative, keyed));
        var host = new FakeHost();
        add(host, 1000, rows.toArray(Row[]::new));
        host.empty(2000);
        host.restart(plan, false, CacheTest.ZERO);
        var actual = new ArrayList<>(host.values(PAIRS));
        actual.addAll(host.values(EXPIRED));
        Collections.sort(actual);
        assertEquals(skip.toString(), expected, actual);
      }
    }
  }

  static Plan upstream(boolean pending) {
    var env = environment();
    var timed =
        WindowSums.source("events").stream(env)
            .assignTimestampsAndWatermarks(
                WatermarkStrategy.<Row>forGenerator(c -> new Stamp())
                    .withTimestampAssigner((r, t) -> (long) r.getField(3))
                    .withIdleness(Duration.ofSeconds(1)))
            .uid("time");
    var latest = timed.keyBy(r -> 1, Types.INT).enableAsyncState().reduce((a, b) -> b).uid("last");
    var lookup =
        AsyncDataStream.unorderedWait(
                latest,
                (AsyncFunction<Row, Row>)
                    (row, result) -> {
                      if (!pending) result.complete(List.of(row));
                    },
                60,
                TimeUnit.SECONDS,
                8)
            .returns(timed.getType())
            .uid("lookup");
    return plan(env, stream(lookup.union(timed(env, "other")), noSkip(), false, true));
  }

  @Test
  public void pendingStartPrecedesIdleAndMatchingWatermark() throws Exception {
    var host = new FakeHost();
    add(host, 1000, event(1, 1, 10));
    host.add("other", 2000, 2, 20);
    host.empty(4000);
    Worker.run(upstream(true), OPTIONS, host);
    assertTrue(host.output.isEmpty());
    host.empty(5000);
    Worker.run(upstream(false), OPTIONS, host);
    assertEquals(List.of("+I[1, 2]"), host.values(PAIRS));
    assertTrue(host.values(OUT).isEmpty());
  }

  static class Meter extends FakeHost {
    long reads, bytes;

    static long size(Queries.Row r) {
      return r.key().tuple().data.length + r.sub().data.length + r.value().length;
    }

    public synchronized List<Queries.Row> query(Query q) throws HttpHost.Retry {
      var result = super.query(q);
      if (q.index().equals("flink_state") || q.index().equals("flink_entry")) {
        reads++;
        for (var r : result) bytes += size(r);
      }
      return result;
    }
  }

  @Test
  public void sharedBufferAccess() throws Exception {
    for (boolean processing : List.of(false, true))
      for (int count : new int[] {1, 512}) {
        var env = environment();
        DataStream<Row> source =
            processing ? WindowSums.source("events").stream(env) : timed(env, "events");
        var input = source.keyBy(r -> (String) r.getField(1), Types.STRING);
        var cep = CEP.pattern(input, pattern(noSkip(), false).within(Duration.ofSeconds(5)));
        var plan =
            plan(
                env,
                (processing ? cep.inProcessingTime() : cep)
                    .process(new Matches(), TIMEOUT.getTypeInfo())
                    .uid("cep"));
        var host = new Meter();
        var starts = new Row[512];
        var ends = new Row[count];
        for (int i = 0; i < starts.length; i++)
          starts[i] = Row.of((long) i, "k" + (i % count), 1L, (long) i + 1);
        for (int i = 0; i < count; i++) ends[i] = Row.of(1000L + i, "k" + i, 2L, 1000L + i);
        add(host, 1000, starts);
        Worker.run(plan, CacheTest.ZERO, host);
        host.resetCounts();
        host.reads = host.bytes = 0;
        host.history.clear();
        add(host, 1050, ends);
        Worker.run(plan, CacheTest.ZERO, host);
        assertEquals(512, host.values(PAIRS).size());
        assertEquals(
            count == 1 ? 2 : 0, host.calls.getOrDefault(Queries.CEP_PREFETCH, 0).intValue());
        var changes =
            host.history.stream()
                .filter(e -> e.input().equals("state") || e.input().equals("entry"))
                .toList();
        long bytes = changes.stream().mapToLong(e -> Meter.size(FakeHost.found(e))).sum();
        System.out.printf(
            "Access %s, %d events, %d queries %d read rows %d bytes, %d writes %d bytes%n",
            processing ? "processing" : "event",
            count,
            host.reads,
            host.keyedRows,
            host.bytes,
            changes.size(),
            bytes);
        assertTrue("keyed queries: " + host.reads, host.reads <= 8);
      }
  }

  @Test
  public void expandedReadPreservesEditsAndStillProbesBeyondLimit() throws Exception {
    var host = new FakeHost();
    var key = new Queries.Key(new Queries.Prefix(1), Bytes.EMPTY);
    var serializer = new Lockable.LockableTypeSerializer<>(LongSerializer.INSTANCE);
    var events = new ArrayList<Host.Event>();
    for (long i = 0; i < Queries.CEP_LIMIT + 2; i++) {
      var bytes = StateCache.encode(serializer, new Lockable<>(i, 1), true);
      events.add(
          new Queries.Row(key, new Bytes(StateRows.number(i)), bytes).event("entry", 1).timed(1));
    }
    host.commit(0, 1, events);
    try (var q = new Queries(host, 1)) {
      var bucket = new StateCache(q, 0).bucket(key, false);
      var first = new Bytes(StateRows.number(1));
      bucket.cell(first, serializer, true).set(null, false);
      for (long i : new long[] {300, Queries.CEP_LIMIT + 1}) {
        var cell = bucket.cell(new Bytes(StateRows.number(i)), serializer, true);
        assertEquals(i, ((Lockable<?>) cell.value).getElement());
      }
      assertFalse(bucket.cell(first, serializer, true).present);
      assertEquals(Integer.valueOf(1), host.calls.get(Queries.CEP_PREFETCH));
      assertEquals(Integer.valueOf(2), host.calls.get(Queries.ENTRY));
    }
  }
}

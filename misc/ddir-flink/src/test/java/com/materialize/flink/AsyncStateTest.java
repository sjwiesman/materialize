// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file at the root of this repository.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

package com.materialize.flink;

import static com.materialize.flink.FakeHost.event;
import static com.materialize.flink.WorkerTest.*;
import static org.junit.Assert.*;

import java.time.Duration;
import java.util.*;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.*;
import org.apache.flink.api.common.state.v2.*;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.common.typeutils.base.LongSerializer;
import org.apache.flink.core.state.StateFutureUtils;
import org.apache.flink.runtime.asyncprocessing.declare.*;
import org.apache.flink.runtime.asyncprocessing.functions.*;
import org.apache.flink.runtime.asyncprocessing.operators.*;
import org.apache.flink.runtime.asyncprocessing.operators.co.*;
import org.apache.flink.runtime.asyncprocessing.operators.windowing.*;
import org.apache.flink.streaming.api.datastream.*;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.co.ProcessJoinFunction;
import org.apache.flink.streaming.api.operators.StreamGroupedReduceAsyncStateOperator;
import org.apache.flink.streaming.api.windowing.assigners.*;
import org.apache.flink.streaming.api.windowing.evictors.CountEvictor;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.types.Row;
import org.apache.flink.util.*;
import org.apache.flink.util.function.ThrowingConsumer;
import org.junit.Test;

public class AsyncStateTest {
  static void assertOperator(Plan plan, String uid, Class<?> type) {
    var node =
        plan.order.stream()
            .filter(n -> uid.equals(n.getTransformationUID()))
            .findFirst()
            .orElseThrow();
    assertEquals(
        type,
        node.getOperatorFactory().getStreamOperatorClass(AsyncStateTest.class.getClassLoader()));
  }

  @Test
  public void exampleRestoresCountsAndOpenWindows() throws Exception {
    var host = new FakeHost();
    host.add(1000, event(1, 2, 1000), event(1, 2, 1000));
    host.add(2000, event(2, 3, 6000));
    host.add(3000, event(1, 5, 5500));
    host.add(4000, event(3, 0, 12000));
    host.empty(5000);
    host.limit = 1;
    for (int p : new int[] {1, 3, 2, 4, 1})
      Worker.run(
          Runner.capture(AsyncTotals.class.getName(), String.valueOf(p)), CacheTest.ZERO, host);
    var plan = Runner.capture(AsyncTotals.class.getName());
    assertOperator(plan, "occurrences", AsyncStreamFlatMap.class);
    assertOperator(plan, "sums", AsyncWindowOperator.class);
    for (var sink : plan.sinks.values()) {
      if (sink.name.equals("occurrences"))
        assertEquals(
            List.of("+I[a, 1, 1]", "+I[a, 1, 2]", "+I[a, 1, 3]", "+I[a, 2, 1]", "+I[a, 3, 1]"),
            host.values(sink).stream().sorted().toList());
      else assertEquals(List.of("+I[a, 5000, 4]", "+I[a, 10000, 8]"), host.values(sink));
    }
  }

  static class Sum implements AggregateFunction<Long, Long, Long> {
    public Long createAccumulator() {
      return 0L;
    }

    public Long add(Long n, Long a) {
      return a + n;
    }

    public Long getResult(Long a) {
      return a;
    }

    public Long merge(Long a, Long b) {
      return a + b;
    }
  }

  static class All extends KeyedProcessFunction<Long, Row, Row> {
    transient ValueState<Long> value;
    transient MapState<Long, Long> map;
    transient ListState<Long> list;
    transient ReducingState<Long> reduce;
    transient AggregatingState<Long, Long> aggregate;

    public void open(OpenContext ignored) {
      var c = getRuntimeContext();
      value = c.getState(new ValueStateDescriptor<>("value", Types.LONG));
      map = c.getMapState(new MapStateDescriptor<>("map", Types.LONG, Types.LONG));
      list = c.getListState(new ListStateDescriptor<>("list", Types.LONG));
      reduce = c.getReducingState(new ReducingStateDescriptor<>("reduce", Long::sum, Types.LONG));
      aggregate =
          c.getAggregatingState(
              new AggregatingStateDescriptor<>("aggregate", new Sum(), Types.LONG));
    }

    static <T> List<T> copy(Iterable<T> it) {
      List<T> result = new ArrayList<>();
      it.forEach(result::add);
      return result;
    }

    void check(long x) {
      assertEquals(x, (long) value.value());
      assertEquals(x, (long) reduce.get());
      assertEquals(x, (long) aggregate.get());
      assertEquals(List.of(x, 2L, 3L), copy(list.get()));
      assertEquals(x, (long) map.get(1L));
      assertTrue(map.contains(1L));
      assertFalse(map.isEmpty());
      assertEquals(Set.of(1L, 2L), new HashSet<>(copy(map.keys())));
      assertEquals(Set.of(x, 2L), new HashSet<>(copy(map.values())));
      assertEquals(2, copy(map.entries()).size());
      assertTrue(map.iterator().hasNext());
      value
          .asyncValue()
          .thenCompose(v -> map.asyncGet(1L).thenApply(n -> n + v))
          .thenCombine(reduce.asyncGet(), Long::sum)
          .thenCombine(aggregate.asyncGet(), Long::sum)
          .thenAccept(n -> assertEquals(4 * x, (long) n));
      value
          .asyncValue()
          .thenConditionallyApply(v -> v == x, v -> v + 1)
          .thenAccept(r -> assertEquals(x + 1, (long) r.f1));
      value
          .asyncValue()
          .thenConditionallyApply(v -> v != x, v -> 0L, v -> v)
          .thenAccept(r -> assertEquals(x, (long) r.f1));
      value
          .asyncValue()
          .thenConditionallyAccept(v -> v == x, v -> assertEquals(x, (long) v))
          .thenAccept(ok -> assertTrue(ok));
      value
          .asyncValue()
          .thenConditionallyAccept(v -> v != x, v -> fail(), v -> assertEquals(x, (long) v))
          .thenAccept(ok -> assertFalse(ok));
      value
          .asyncValue()
          .thenConditionallyCompose(v -> v == x, v -> reduce.asyncGet())
          .thenAccept(r -> assertEquals(x, (long) r.f1));
      value
          .asyncValue()
          .thenConditionallyCompose(v -> v != x, v -> map.asyncGet(2L), v -> aggregate.asyncGet())
          .thenAccept(r -> assertEquals(x, (long) r.f1));
      map.asyncContains(3L).thenAccept(v -> assertFalse(v));
      map.asyncIsEmpty().thenAccept(v -> assertFalse(v));
      map.asyncEntries()
          .thenAccept(
              it -> {
                assertFalse(it.isEmpty());
                var seen = new HashMap<Long, Long>();
                it.onNext(
                        e -> {
                          seen.put(e.getKey(), e.getValue());
                        })
                    .thenAccept(done -> assertEquals(Map.of(1L, x, 2L, 2L), seen));
              });
      map.asyncKeys()
          .thenCompose(
              it ->
                  it.<Long>onNext(
                      k -> {
                        return map.asyncGet(k);
                      }))
          .thenAccept(items -> assertEquals(Set.of(x, 2L), new HashSet<>(items)));
      StateFutureUtils.toIterable(map.asyncValues())
          .thenAccept(items -> assertEquals(Set.of(x, 2L), new HashSet<>(copy(items))));
      list.asyncGet()
          .thenCompose(
              it ->
                  it.<Long>onNext(
                      n -> {
                        return value.asyncValue().thenApply(v -> v + n);
                      }))
          .thenAccept(items -> assertEquals(List.of(x + x, x + 2, x + 3), new ArrayList<>(items)));
    }

    public void processElement(Row r, Context ctx, Collector<Row> out) {
      long x = (long) r.getField(3);
      if (x == 10 * ctx.getCurrentKey()) assertNull(value.value());
      else check(x - 1);
      for (State state : List.of(value, list, map, reduce, aggregate)) state.clear();
      value.update(x);
      list.update(List.of(x));
      list.add(2L);
      list.addAll(List.of(3L));
      map.put(1L, x);
      map.putAll(Map.of(2L, 2L, 3L, 3L));
      map.remove(3L);
      reduce.add(x);
      aggregate.add(x);
      check(x);
      StateFutureUtils.combineAll(
              List.of(
                  value.asyncClear(),
                  list.asyncClear(),
                  map.asyncClear(),
                  reduce.asyncClear(),
                  aggregate.asyncClear()))
          .thenCompose(done -> list.asyncGet())
          .thenAccept(it -> assertTrue(it.isEmpty()));
      value
          .asyncUpdate(x)
          .thenCompose(done -> list.asyncUpdate(List.of(x)))
          .thenCompose(done -> list.asyncAdd(2L))
          .thenCompose(done -> list.asyncAddAll(List.of(3L)))
          .thenCompose(done -> map.asyncPut(1L, x))
          .thenCompose(done -> map.asyncPutAll(Map.of(2L, 2L, 3L, 3L)))
          .thenCompose(done -> map.asyncRemove(3L))
          .thenCompose(done -> reduce.asyncAdd(x))
          .thenCompose(done -> aggregate.asyncAdd(x))
          .thenAccept(
              done -> {
                check(x);
                out.collect(Row.of(x));
              });
    }
  }

  static DataStream<Row> all(DataStream<Row> input) {
    return input
        .keyBy(r -> (Long) r.getField(0), Types.LONG)
        .enableAsyncState()
        .process(new All(), ONE)
        .uid("all");
  }

  @Test
  public void allKindsAndCallbacks() throws Exception {
    var host = new FakeHost();
    host.add(1000, 1, 10);
    host.add(2000, 2, 20);
    host.add(3000, 1, 11);
    host.add(4000, 2, 21);
    var env = environment();
    all(WindowSums.source("events").stream(env)).sinkTo(OUT);
    var plan = new Plan(env.getStreamGraph());
    assertOperator(plan, "all", AsyncKeyedProcessOperator.class);
    host.restart(plan, true, CacheTest.ZERO);
    Comparison.results.clear();
    var local = StreamExecutionEnvironment.createLocalEnvironment(1);
    all(local.fromData(
            List.of(event(1, 2, 10), event(2, 2, 20), event(1, 2, 11), event(2, 2, 21)),
            Column.rowType(WindowSums.source("events").columns)))
        .sinkTo(new Comparison.Collect());
    local.execute("state kinds");
    assertEquals(List.of("+I[10]", "+I[20]", "+I[11]", "+I[21]"), host.values(OUT));
    assertEquals(
        Comparison.results.stream().sorted().toList(), host.values(OUT).stream().sorted().toList());
  }

  static class Fail extends All {
    public void processElement(Row r, Context ctx, Collector<Row> out) {
      value
          .asyncUpdate(1L)
          .thenCompose(done -> value.asyncValue())
          .thenAccept(
              n -> {
                out.collect(Row.of(n));
                throw new Exception("callback failed");
              });
    }
  }

  @Test(timeout = 10000)
  public void failedCallbackCannotCommit() throws Exception {
    var env = environment();
    WindowSums.source("events").stream(env)
        .keyBy(r -> 1L, Types.LONG)
        .enableAsyncState()
        .process(new Fail(), ONE)
        .uid("fail")
        .sinkTo(OUT);
    var host = new FakeHost();
    host.add(1000, 1, 10);
    var plan = new Plan(env.getStreamGraph());
    Throwable failure = assertThrows(Exception.class, () -> Worker.run(plan, OPTIONS, host));
    while (failure.getCause() != null) failure = failure.getCause();
    assertEquals("callback failed", failure.getMessage());
    assertEquals(0, host.commits);
  }

  static class Declared extends DeclaringAsyncKeyedProcessFunction<Integer, Row, Row> {
    transient ValueState<Long> sum;
    transient DeclaredVariable<Long> id;

    public void open(OpenContext ignored) {
      sum = getRuntimeContext().getState(new ValueStateDescriptor<>("v", Types.LONG));
    }

    public void declareVariables(DeclarationContext d) {
      id = d.declareVariable(LongSerializer.INSTANCE, "id", () -> 0L);
    }

    public ThrowingConsumer<Row, Exception> declareProcess(
        DeclarationContext d, Context ctx, Collector<Row> out) {
      return row -> {
        id.set((Long) row.getField(0));
        sum.asyncValue()
            .thenCompose(s -> sum.asyncUpdate((s == null ? 0L : s) + id.get()))
            .thenAccept(
                done -> {
                  if (id.get() == 1L) {
                    ctx.timerService().registerEventTimeTimer(100);
                    ctx.timerService().registerProcessingTimeTimer(5000);
                  }
                });
      };
    }

    public ThrowingConsumer<Long, Exception> declareOnTimer(
        DeclarationContext d, OnTimerContext ctx, Collector<Row> out) {
      return t -> sum.asyncValue().thenAccept(s -> out.collect(Row.of(s + t)));
    }
  }

  static class Classic extends KeyedProcessFunction<Integer, Row, Row> {
    transient org.apache.flink.api.common.state.ValueState<Long> sum;

    public void open(OpenContext ignored) {
      sum =
          getRuntimeContext()
              .getState(
                  new org.apache.flink.api.common.state.ValueStateDescriptor<>("v", Types.LONG));
    }

    public void processElement(Row r, Context ctx, Collector<Row> out) throws Exception {
      long id = (long) r.getField(0);
      Long s = sum.value();
      sum.update((s == null ? 0L : s) + id);
      if (id == 1) {
        ctx.timerService().registerEventTimeTimer(100);
        ctx.timerService().registerProcessingTimeTimer(5000);
      }
    }

    public void onTimer(long t, OnTimerContext ctx, Collector<Row> out) throws Exception {
      out.collect(Row.of(t + sum.value()));
    }
  }

  static Plan alarms(int width, boolean async) {
    var env = environment();
    var keyed = timed(env, "events").keyBy(r -> 1, Types.INT);
    if (async) keyed.enableAsyncState();
    keyed
        .process(async ? new Declared() : new Classic(), ONE)
        .setParallelism(width)
        .uid("alarms")
        .sinkTo(OUT);
    return new Plan(env.getStreamGraph());
  }

  @Test
  public void stateAndTimersAcrossModesAndWidths() throws Exception {
    for (boolean start : List.of(true, false))
      for (boolean change : List.of(false, true)) {
        var host = new FakeHost();
        host.add(1000, 1, 10);
        host.add(2000, 2, 20);
        host.empty(6000);
        host.add(7000, 3, 200);
        host.limit = 1;
        boolean mode = start;
        for (int p : new int[] {1, 4, 2, 3}) {
          Worker.run(alarms(p, mode), CacheTest.ZERO, host);
          if (change) mode = !mode;
        }
        assertEquals(List.of("+I[5003]", "+I[106]"), host.values(OUT));
      }
  }

  static class Both extends DeclaringAsyncKeyedCoProcessFunction<Integer, Row, Row, Row> {
    transient ReducingState<Long> sum;

    public void open(OpenContext ignored) {
      sum =
          getRuntimeContext()
              .getReducingState(new ReducingStateDescriptor<>("sum", Long::sum, Types.LONG));
    }

    public ThrowingConsumer<Row, Exception> declareProcess1(
        DeclarationContext d, Context ctx, Collector<Row> out) {
      return r ->
          sum.asyncAdd((Long) r.getField(0))
              .thenAccept(done -> ctx.timerService().registerEventTimeTimer(100));
    }

    public ThrowingConsumer<Row, Exception> declareProcess2(
        DeclarationContext d, Context ctx, Collector<Row> out) {
      return r -> sum.asyncAdd(10 * (Long) r.getField(0));
    }

    public ThrowingConsumer<Long, Exception> declareOnTimer(
        DeclarationContext d, OnTimerContext ctx, Collector<Row> out) {
      return t ->
          sum.asyncGet()
              .thenAccept(
                  s -> {
                    assertEquals(64L, (long) s);
                    out.collect(Row.of(s));
                  });
    }
  }

  @Test
  public void declaredCoProcessAndDelayedWatermark() throws Exception {
    for (boolean delay : List.of(false, true)) {
      var env = environment();
      var left = timed(env, "left").keyBy(r -> 1, Types.INT);
      var right = timed(env, "right").keyBy(r -> 1, Types.INT);
      var both = left.connect(right).enableAsyncState();
      var out =
          delay
              ? both.transform(
                  "delayed",
                  ONE,
                  new AsyncKeyedCoProcessOperatorWithWatermarkDelay<>(new Both(), 5))
              : both.process(new Both(), ONE);
      out.uid("both").keyBy(r -> 1, Types.INT).process(new ReadMark(), ONE).uid("read").sinkTo(OUT);
      var host = new FakeHost();
      host.add("left", 1000, 1, 10);
      host.add("right", 2000, 2, 40);
      host.add("left", 3000, 3, 120);
      host.add("right", 4000, 4, 130);
      var plan = new Plan(env.getStreamGraph());
      assertOperator(
          plan,
          "both",
          delay
              ? AsyncKeyedCoProcessOperatorWithWatermarkDelay.class
              : AsyncKeyedCoProcessOperator.class);
      host.restart(plan, false);
      assertEquals(List.of(delay ? "+I[35]" : "+I[40]"), host.values(OUT));
    }
  }

  static Plan join(boolean async) {
    var env = environment();
    joined(timed(env, "left"), timed(env, "right"), async).sinkTo(OUT);
    var plan = new Plan(env.getStreamGraph());
    if (async) assertOperator(plan, "join", AsyncIntervalJoinOperator.class);
    return plan;
  }

  static DataStream<Row> joined(DataStream<Row> left, DataStream<Row> right, boolean async) {
    var l = left.keyBy(r -> 1, Types.INT);
    var r = right.keyBy(x -> 1, Types.INT);
    var join = l.intervalJoin(r).between(Duration.ZERO, Duration.ofMillis(100));
    if (async) join.enableAsyncState();
    return join.process(
            new ProcessJoinFunction<Row, Row, Row>() {
              public void processElement(Row a, Row b, Context ctx, Collector<Row> out) {
                out.collect(Row.of((long) a.getField(0) + (long) b.getField(0)));
              }
            },
            ONE)
        .uid("join");
  }

  static DataStream<Row> reference(StreamExecutionEnvironment local, Row... rows) {
    return local
        .fromData(List.of(rows), Column.rowType(WindowSums.source("events").columns))
        .assignTimestampsAndWatermarks(
            WatermarkStrategy.<Row>forGenerator(c -> new Stamp())
                .withTimestampAssigner((r, t) -> (long) r.getField(3)));
  }

  @Test
  public void joinBufferSurvivesModeSwitch() throws Exception {
    Comparison.results.clear();
    var local = StreamExecutionEnvironment.createLocalEnvironment(1);
    joined(
            reference(local, event(1, 2, 10), event(4, 2, 111)),
            reference(local, event(2, 2, 110), event(8, 2, 112)),
            true)
        .sinkTo(new Comparison.Collect());
    local.execute("async interval join");
    assertEquals(List.of("+I[12]", "+I[3]"), Comparison.results.stream().sorted().toList());
    for (boolean start : List.of(true, false)) {
      var host = new FakeHost();
      host.add("left", 1000, 1, 10);
      host.add("right", 2000, 2, 110);
      host.add("left", 3000, 4, 111);
      host.add("right", 4000, 8, 112);
      host.limit = 1;
      for (boolean mode : List.of(start, !start, !start, start))
        Worker.run(join(mode), CacheTest.ZERO, host);
      assertEquals(
          Comparison.results.stream().sorted().toList(),
          host.values(OUT).stream().sorted().toList());
    }
  }

  static DataStream<Row> windows(DataStream<Row> input, boolean async, boolean evict) {
    var keyed = input.map(row -> Row.of(row.getField(0)), ONE).keyBy(row -> 1, Types.INT);
    if (async) keyed.enableAsyncState();
    var windows =
        keyed.window(SlidingEventTimeWindows.of(Duration.ofMillis(3000), Duration.ofMillis(1000)));
    if (evict) windows.evictor(CountEvictor.of(2));
    return windows
        .reduce((a, b) -> Row.of((long) a.getField(0) + (long) b.getField(0)))
        .uid("window");
  }

  static Plan windowPlan(boolean async, boolean evict) {
    var env = environment();
    windows(timed(env, "events"), async, evict).sinkTo(OUT);
    return new Plan(env.getStreamGraph());
  }

  static FakeHost windowRows() {
    var host = new FakeHost();
    host.add(1000, 1, 1100);
    host.add(2000, 2, 1200);
    host.add(3000, 3, 1300);
    host.add(4000, 4, 2100);
    host.add(5000, 0, 7000);
    return host;
  }

  @Test
  public void windowNamespacesAndEvictionAcrossRestarts() throws Exception {
    for (boolean evict : List.of(false, true)) {
      var plan = windowPlan(true, evict);
      assertOperator(
          plan, "window", evict ? AsyncEvictingWindowOperator.class : AsyncWindowOperator.class);
      var legacy = windowPlan(false, evict);
      for (boolean change : List.of(false, true)) {
        var host = windowRows();
        host.limit = 1;
        for (int i = 0; i < host.cuts.size(); i++)
          Worker.run(change && i % 2 == 1 ? legacy : plan, CacheTest.ZERO, host);
        assertEquals(
            evict
                ? List.of("+I[5]", "+I[7]", "+I[7]", "+I[4]")
                : List.of("+I[6]", "+I[10]", "+I[10]", "+I[4]"),
            host.values(OUT));
      }
    }
  }

  @Test
  public void rejectsMergingWindows() throws Exception {
    var env = environment();
    var host = windowRows();
    var e =
        assertThrows(
            Exception.class,
            () -> {
              timed(env, "events")
                  .keyBy(r -> 1, Types.INT)
                  .enableAsyncState()
                  .window(EventTimeSessionWindows.withGap(Duration.ofSeconds(1)))
                  .reduce((a, b) -> a)
                  .uid("session")
                  .sinkTo(
                      new MzSink(
                          "events_out",
                          WindowSums.source("events").columns.toArray(Column[]::new)));
              Worker.run(new Plan(env.getStreamGraph()), OPTIONS, host);
            });
    assertTrue(e.toString(), e.toString().toLowerCase().contains("merg"));
    assertEquals(0, host.commits);
  }

  static Plan reduce(boolean async) {
    var env = environment();
    var keyed =
        WindowSums.source("events").stream(env)
            .map(r -> Row.of(r.getField(0)), ONE)
            .keyBy(r -> 1, Types.INT);
    if (async) keyed.enableAsyncState();
    keyed
        .reduce((a, b) -> Row.of((long) a.getField(0) + (long) b.getField(0)))
        .uid("reduce")
        .sinkTo(OUT);
    var plan = new Plan(env.getStreamGraph());
    if (async) assertOperator(plan, "reduce", StreamGroupedReduceAsyncStateOperator.class);
    return plan;
  }

  @Test
  public void reduceSwitchesBothWays() throws Exception {
    var host = windowRows();
    host.limit = 1;
    for (int i = 0; i < 5; i++) Worker.run(reduce(i % 2 == 0), CacheTest.ZERO, host);
    assertEquals(List.of("+I[1]", "+I[3]", "+I[6]", "+I[10]", "+I[10]"), host.values(OUT));
  }

  @Test
  public void miniClusterWindows() throws Exception {
    for (boolean evict : List.of(false, true)) {
      Comparison.results.clear();
      var local = StreamExecutionEnvironment.createLocalEnvironment(1);
      var timed =
          reference(
              local, event(1, 2, 1100), event(2, 2, 1200), event(3, 2, 1300), event(4, 2, 2100));
      // The classic operator is the reference for eviction. Flink 2.4's
      // async evictor shares one default namespace across all windows.
      windows(timed, !evict, evict).sinkTo(new Comparison.Collect());
      local.execute("windows");
      var host = windowRows();
      host.restart(windowPlan(true, evict), false);
      assertEquals(Comparison.results, host.values(OUT));
    }
  }

  static class Lookup extends RichFlatMapFunction<Row, Row> {
    final int entries;
    transient ValueState<Long> offset;
    transient MapState<Long, Long> data;

    Lookup(int entries) {
      this.entries = entries;
    }

    public void open(OpenContext ctx) {
      offset = getRuntimeContext().getState(new ValueStateDescriptor<>("offset", Types.LONG));
      if (entries > 0)
        data =
            getRuntimeContext()
                .getMapState(new MapStateDescriptor<>("data", Types.LONG, Types.LONG));
    }

    public void flatMap(Row row, Collector<Row> out) {
      offset
          .asyncValue()
          .thenAccept(
              key -> {
                if (key == null) {
                  offset.update((long) entries);
                  for (long j = 1; j <= entries; j++) data.put(j, j);
                } else if (entries == 0) out.collect(Row.of(key));
                else data.asyncGet(key).thenAccept(v -> out.collect(Row.of(v)));
              });
    }
  }

  @Test
  public void coldReadsPerEvent() throws Exception {
    int n = 64;
    Row[] rows = new Row[n];
    for (int i = 0; i < n; i++) rows[i] = event(i, 2, 100);
    for (int size : new int[] {0, 1, 300}) {
      var env = environment();
      WindowSums.source("events").stream(env)
          .keyBy(r -> (Long) r.getField(0), Types.LONG)
          .enableAsyncState()
          .flatMap(new Lookup(size), ONE)
          .uid("lookup")
          .sinkTo(OUT);
      var plan = new Plan(env.getStreamGraph());
      var host = new FakeHost();
      host.add(1000, rows);
      Worker.run(plan, CacheTest.ZERO, host);
      host.resetCounts();
      host.add(2000, rows);
      Worker.run(plan, CacheTest.ZERO, host);
      assertEquals(Collections.nCopies(n, "+I[" + size + "]"), host.values(OUT));
      int batches = host.calls.getOrDefault(Queries.PREFETCH, 0);
      int points = host.calls.getOrDefault(Queries.ENTRY, 0);
      System.out.printf(
          "entries=%d events=%d batches=%d points=%d rows=%d%n",
          size, n, batches, points, host.keyedRows);
      assertEquals(1, batches);
      assertEquals(size > 256 ? n : 0, points);
      assertEquals(n * (1 + Math.min(size, 257)) + points, host.keyedRows);
    }
  }

  static class ClassicAll extends KeyedProcessFunction<Long, Row, Row> {
    public void processElement(Row row, Context ctx, Collector<Row> out) throws Exception {
      var c = getRuntimeContext();
      var value =
          c.getState(
              new org.apache.flink.api.common.state.ValueStateDescriptor<>("value", Types.LONG));
      var list =
          c.getListState(
              new org.apache.flink.api.common.state.ListStateDescriptor<>("list", Types.LONG));
      var map =
          c.getMapState(
              new org.apache.flink.api.common.state.MapStateDescriptor<>(
                  "map", Types.LONG, Types.LONG));
      var reduce =
          c.getReducingState(
              new org.apache.flink.api.common.state.ReducingStateDescriptor<>(
                  "reduce", Long::sum, Types.LONG));
      var aggregate =
          c.getAggregatingState(
              new org.apache.flink.api.common.state.AggregatingStateDescriptor<>(
                  "aggregate", new Sum(), Types.LONG));
      long x = (long) row.getField(3);
      assertEquals(x - 1, (long) value.value());
      assertEquals(List.of(x - 1, 2L, 3L), All.copy(list.get()));
      assertEquals(x - 1, (long) map.get(1L));
      assertEquals(x - 1, (long) reduce.get());
      assertEquals(x - 1, (long) aggregate.get());
      value.update(x);
      list.update(List.of(x, 2L, 3L));
      map.put(1L, x);
      reduce.add(1L);
      aggregate.add(1L);
      out.collect(Row.of(x));
    }
  }

  @Test
  public void allDescriptorsSwitchBothWays() throws Exception {
    var host = new FakeHost();
    host.limit = 1;
    for (int i = 0; i < 3; i++) {
      var env = environment();
      var input = WindowSums.source("events").stream(env);
      var stream =
          i == 1
              ? input
                  .keyBy(r -> (Long) r.getField(0), Types.LONG)
                  .process(new ClassicAll(), ONE)
                  .uid("all")
              : all(input);
      stream.sinkTo(OUT);
      host.add(1000L * (i + 1), 1, 10 + i);
      Worker.run(new Plan(env.getStreamGraph()), CacheTest.ZERO, host);
    }
    assertEquals(List.of("+I[10]", "+I[11]", "+I[12]"), host.values(OUT));
  }

  @Test
  public void rejectsSharedWindowListInEitherMode() throws Exception {
    for (boolean async : List.of(false, true)) {
      var host =
          new FakeHost() {
            public synchronized long commit(long after, long at, List<Event> events) {
              if (at != 1000) return super.commit(after, at, events);
              // An unbound evictor writes a single list under
              // TimeWindow.Serializer.createInstance().
              var ser = new TimeWindow.Serializer();
              var ns = new Bytes(StateCache.encode(ser, ser.createInstance(), false));
              var legacy = new ArrayList<>(events);
              var row =
                  found(
                      events.stream()
                          .filter(e -> e.input().equals("entry"))
                          .findFirst()
                          .orElseThrow());
              legacy.removeIf(e -> e.input().equals("entry"));
              legacy.add(new Queries.Row(row.key(), ns, row.value()).event("entry", 1).timed(at));
              return super.commit(after, at, legacy);
            }
          };
      host.add(1000, 1, 1100);
      Worker.run(windowPlan(true, true), CacheTest.ZERO, host);
      host.add(2000, 2, 2100);
      Throwable e =
          assertThrows(
              Exception.class, () -> Worker.run(windowPlan(async, true), CacheTest.ZERO, host));
      while (e.getCause() != null) e = e.getCause();
      assertTrue(e.toString(), e.getMessage().contains("evictor"));
      assertEquals(1000, host.last);
    }
  }

  @Test
  public void switchingCannotDropClassicTtl() throws Exception {
    var host = new FakeHost();
    host.add(1000, 1, 10);
    Worker.run(expiring("alarms", false), OPTIONS, host);
    host.add(2000, 2, 20);
    var failure =
        assertThrows(IllegalStateException.class, () -> Worker.run(alarms(1, true), OPTIONS, host));
    assertTrue(failure.toString(), failure.getMessage().contains("serializer"));
    assertEquals(1000, host.last);
  }
}

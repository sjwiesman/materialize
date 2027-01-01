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
import java.util.concurrent.TimeUnit;
import org.apache.flink.api.common.eventtime.*;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.datastream.*;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.async.AsyncFunction;
import org.apache.flink.streaming.api.functions.co.KeyedCoProcessFunction;
import org.apache.flink.types.Row;
import org.apache.flink.util.Collector;
import org.junit.Test;

public class IdlenessTest {
  private static DataStream<Row> idle(StreamExecutionEnvironment env, String name) {
    return WindowSums.source(name).stream(env)
        .assignTimestampsAndWatermarks(
            WatermarkStrategy.<Row>forGenerator(c -> new Stamp())
                .withIdleness(Duration.ofSeconds(1))
                .withTimestampAssigner((row, t) -> (long) row.getField(3)))
        .uid(name);
  }

  static class Fire extends KeyedProcessFunction<Integer, Row, Row> {
    public void processElement(Row row, Context ctx, Collector<Row> out) {
      if ((long) row.getField(0) == 1L) ctx.timerService().registerEventTimeTimer(5000);
    }

    public void onTimer(long time, OnTimerContext ctx, Collector<Row> out) {
      out.collect(Row.of(time));
    }
  }

  private static Plan timer(AsyncFunction<Row, Row> fn) {
    return timer(fn, 1);
  }

  private static Plan timer(AsyncFunction<Row, Row> fn, int width) {
    var env = environment();
    var left = idle(env, "left");
    if (fn != null)
      left =
          AsyncDataStream.orderedWait(left, fn, 60, TimeUnit.SECONDS, 8)
              .returns(left.getType())
              .setParallelism(width)
              .uid("lookup");
    left.union(timed(env, "right"))
        .keyBy(row -> 1, Types.INT)
        .process(new Fire(), ONE)
        .uid("timer")
        .sinkTo(OUT);
    return new Plan(env.getStreamGraph());
  }

  private static FakeHost quiet() {
    var host = new FakeHost();
    host.add("left", 1000, 1, 10);
    host.add("right", 2000, 2, 8000);
    host.empty(3000);
    return host;
  }

  @Test
  public void statusAloneLoadsTimerBucket() throws Exception {
    var host = quiet();
    var plan = timer(null);
    host.restart(plan, false);
    assertFalse(host.calls.containsKey(Queries.TIMERS));
    host.empty(4000);
    host.restart(plan, false);
    assertTrue(host.calls.containsKey(Queries.TIMERS));
    assertEquals(List.of("+I[5000]"), host.values(OUT));
    assertEquals(4000, host.output.get(0).at());
  }

  @Test
  public void enablesIdlenessOnExistingChannelMarks() throws Exception {
    var env = environment();
    timed(env, "left")
        .union(timed(env, "right"))
        .keyBy(r -> 1, Types.INT)
        .process(new Fire(), ONE)
        .uid("timer")
        .sinkTo(OUT);
    var host = quiet();
    Worker.run(new Plan(env.getStreamGraph()), OPTIONS, host);
    assertTrue(host.output.isEmpty());
    host.empty(4000);
    host.empty(6000);
    host.restart(timer(null), false);
    assertEquals(List.of("+I[5000]"), host.values(OUT));
    assertEquals(6000, host.output.get(0).at());
  }

  @Test
  public void returningDataPrecedesIdleCheck() throws Exception {
    var host = quiet();
    host.add("left", 4000, 3, 20);
    host.empty(5000);
    host.empty(7000);
    Worker.run(timer(null), OPTIONS, host);
    assertEquals(List.of("+I[5000]"), host.values(OUT));
    assertEquals(7000, host.output.get(0).at());
  }

  @Test
  public void pendingLookupPreventsIdle() throws Exception {
    var host = quiet();
    host.empty(4000);
    Worker.run(timer((row, result) -> {}), OPTIONS, host);
    assertTrue(host.output.isEmpty());
    host.empty(5000);
    Worker.run(timer((row, result) -> result.complete(List.of(row))), OPTIONS, host);
    assertEquals(List.of("+I[5000]"), host.values(OUT));
    assertEquals(5000, host.output.get(0).at());
  }

  private static Plan emptyResult(boolean pending) {
    var env = environment();
    var left =
        WindowSums.source("left").stream(env)
            .assignTimestampsAndWatermarks(
                WatermarkStrategy.<Row>noWatermarks().withIdleness(Duration.ofSeconds(1)))
            .uid("left");
    AsyncDataStream.orderedWait(
            left,
            (AsyncFunction<Row, Row>)
                (row, out) -> {
                  if (!pending) out.complete(List.of());
                },
            60,
            TimeUnit.SECONDS,
            8)
        .returns(left.getType())
        .uid("lookup")
        .union(timed(env, "right"))
        .keyBy(r -> 1, Types.INT)
        .process(new Fire(), ONE)
        .uid("timer")
        .sinkTo(OUT);
    return new Plan(env.getStreamGraph());
  }

  @Test
  public void replayThatEmitsNothingStillReleasesIdle() throws Exception {
    var host = new FakeHost();
    host.add("left", 1000, 2, 10);
    host.add("right", 2000, 1, 8000);
    host.empty(4000);
    Worker.run(emptyResult(true), OPTIONS, host);
    assertTrue(host.output.isEmpty());
    host.empty(5000);
    Worker.run(emptyResult(false), OPTIONS, host);
    assertEquals(List.of("+I[5000]"), host.values(OUT));
  }

  @Test
  public void idleLookupRescalesWithPendingRecord() throws Exception {
    var host = quiet();
    host.empty(4000);
    Worker.run(timer((row, result) -> {}), OPTIONS, host);
    host.empty(5000);
    Worker.run(timer((row, result) -> {}, 3), OPTIONS, host);
    assertTrue(host.output.isEmpty());
    host.empty(6000);
    Worker.run(timer((row, result) -> result.complete(List.of(row)), 2), OPTIONS, host);
    assertEquals(List.of("+I[5000]"), host.values(OUT));
    assertEquals(6000, host.output.get(0).at());
  }

  @Test
  public void completionBetweenTicksPrecedesIdle() throws Exception {
    var host =
        new FakeHost() {
          @Override
          public synchronized long commit(long after, long at, List<Event> events) {
            long result = super.commit(after, at, events);
            if (at == 4000)
              AsyncIoTest.Controlled.call.getNow(null).complete(List.of(Row.of(1L, "a", 2L, 10L)));
            return result;
          }
        };
    AsyncIoTest.Controlled.call = new java.util.concurrent.CompletableFuture<>();
    host.add("left", 1000, 1, 10);
    host.add("right", 2000, 2, 8000);
    host.empty(3000);
    host.empty(4000);
    host.empty(5000);
    Worker.run(timer(new AsyncIoTest.Controlled()), OPTIONS, host);
    assertEquals(List.of("+I[5000]"), host.values(OUT));
    assertEquals(5000, host.output.get(0).at());
  }

  static class Both extends KeyedCoProcessFunction<Integer, Row, Row, Row> {
    public void processElement1(Row row, Context ctx, Collector<Row> out) {
      ctx.timerService().registerEventTimeTimer(5000);
      out.collect(Row.of(ctx.timerService().currentWatermark()));
    }

    public void processElement2(Row row, Context ctx, Collector<Row> out) {}

    public void onTimer(long time, OnTimerContext ctx, Collector<Row> out) {
      out.collect(Row.of(time));
    }
  }

  @Test
  public void twoPortsRestoreAfterLaggingPortReturns() throws Exception {
    for (boolean async : List.of(false, true)) {
      var env = environment();
      var both =
          idle(env, "left")
              .keyBy(r -> 1, Types.INT)
              .connect(timed(env, "right").keyBy(r -> 1, Types.INT));
      if (async) both.enableAsyncState();
      both.process(new Both(), ONE).uid("both").sinkTo(OUT);
      var host = quiet();
      host.empty(4000);
      host.add("left", 5000, 3, 20);
      host.add("left", 6000, 4, 30);
      host.restart(new Plan(env.getStreamGraph()), false);
      assertEquals(
          List.of("+I[" + Long.MIN_VALUE + "]", "+I[5000]", "+I[8000]", "+I[8000]"),
          host.values(OUT));
      assertEquals(4000, host.output.get(1).at());
    }
  }

  @Test
  public void reactivatedChannelStaysUnalignedAcrossRestart() throws Exception {
    var env = environment();
    idle(env, "left")
        .union(timed(env, "right"))
        .keyBy(r -> 1, Types.INT)
        .process(new ReadMark(), ONE)
        .uid("read")
        .sinkTo(OUT);
    var host = quiet();
    host.empty(4000);
    host.add("left", 5000, 3, 20);
    host.add("right", 6000, 4, 10000);
    host.add("left", 7000, 5, 30);
    host.restart(new Plan(env.getStreamGraph()), true);
    assertEquals(
        List.of(
            "+I[" + Long.MIN_VALUE + "]",
            "+I[" + Long.MIN_VALUE + "]",
            "+I[8000]",
            "+I[8000]",
            "+I[10000]"),
        host.values(OUT));
  }

  @Test
  public void allIdleFlushesMaximum() throws Exception {
    var env = environment();
    idle(env, "left")
        .union(idle(env, "right"))
        .keyBy(r -> 1, Types.INT)
        .process(new Fire(), ONE)
        .uid("timer")
        .sinkTo(OUT);
    var host = new FakeHost();
    host.add("right", 1000, 2, 8000);
    host.add("left", 2000, 1, 10);
    host.empty(3000);
    host.empty(4000);
    host.empty(5000);
    host.restart(new Plan(env.getStreamGraph()), false);
    assertEquals(List.of("+I[5000]"), host.values(OUT));
    assertEquals(5000, host.output.get(0).at());
  }

  private static Plan parallel(int width) {
    var env = environment();
    env.setParallelism(width);
    WindowSums.source("events").stream(env)
        .assignTimestampsAndWatermarks(
            WatermarkStrategy.<Row>forMonotonousTimestamps()
                .withTimestampAssigner((r, t) -> (long) r.getField(3))
                .withIdleness(Duration.ofSeconds(1)))
        .uid("time")
        .keyBy(r -> 1, Types.INT)
        .process(new Fire(), ONE)
        .uid("timer")
        .sinkTo(OUT);
    return new Plan(env.getStreamGraph());
  }

  @Test
  public void emptySubtasksAfterSplitSnapshotAndRescale() throws Exception {
    var host = new FakeHost();
    host.partSize = 1;
    host.cuts.add(
        new FakeHost.Batch(
            1001L,
            Map.of(
                "events",
                List.of(
                    FakeHost.change(1, "a", 2, 10, 1000, 1),
                    FakeHost.change(1, "a", 2, 8000, 1000, 1)))));
    host.failure = FakeHost.Failure.AFTER;
    assertThrows(FakeHost.Crash.class, () -> Worker.run(parallel(1), OPTIONS, host, 1));
    assertTrue(host.output.isEmpty());
    host.failure = FakeHost.Failure.NONE;
    Worker.run(parallel(3), OPTIONS, host, 1);
    assertTrue(host.output.isEmpty());
    host.empty(2000);
    host.empty(3000);
    host.empty(4000);
    host.restart(parallel(3), false);
    assertEquals(List.of("+I[5000]"), host.values(OUT));
    assertTrue(host.output.get(0).at() >= 3000);
  }

  private static void row(FakeHost host, String name, long at, long id, long value, long ts) {
    host.cuts.add(
        new FakeHost.Batch(
            at + 1, Map.of(name, List.of(FakeHost.change(id, "a", value, ts, at, 1)))));
  }

  @Test
  public void returningRowsOnlyAffectOpenWindows() throws Exception {
    var host = new FakeHost();
    row(host, "events", 1000, 1, 2, 1000);
    row(host, "quiet", 2000, 2, 3, 2000);
    row(host, "events", 3000, 3, 7, 6000);
    host.empty(4000);
    host.empty(5000);
    host.empty(6000);
    var plan = Runner.capture(IdleWindows.class.getName(), "2", "1000");
    var sink = plan.sinks.values().iterator().next();
    host.restart(plan, true);
    assertEquals(List.of("+I[a, 5000, 5]"), host.values(sink));
    row(host, "quiet", 7000, 4, 100, 3000);
    row(host, "quiet", 8000, 5, 11, 7000);
    row(host, "quiet", 9000, 6, 0, 11000);
    host.empty(10000);
    host.empty(11000);
    host.restart(Runner.capture(IdleWindows.class.getName(), "3", "1000"), true);
    assertEquals(List.of("+I[a, 5000, 5]", "+I[a, 10000, 18]"), host.values(sink));
  }

  static class Order extends KeyedProcessFunction<Integer, Row, Row> {
    public void processElement(Row row, Context ctx, Collector<Row> out) {
      if ((long) row.getField(0) == 1L) ctx.timerService().registerEventTimeTimer(5000);
      else out.collect(Row.of(2L));
    }

    public void onTimer(long time, OnTimerContext ctx, Collector<Row> out) {
      out.collect(Row.of(time));
    }
  }

  @Test
  public void emptyChannelMatchesMiniCluster() throws Exception {
    var local = StreamExecutionEnvironment.createLocalEnvironment(1);
    local.setParallelism(1);
    var fast =
        local
            .fromData(List.of(Row.of(1L)), ONE)
            .assignTimestampsAndWatermarks(
                WatermarkStrategy.<Row>forGenerator(c -> new Stamp())
                    .withTimestampAssigner((r, t) -> 8000));
    // Keep the quiet source open until Flink excludes it. Its timestamp operator
    // must have a separate mailbox so the periodic callback can run.
    var slow =
        local
            .fromData(List.of(Row.of(2L)), ONE)
            .map(
                row -> {
                  long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
                  while (Comparison.results.isEmpty() && System.nanoTime() < until)
                    Thread.sleep(10);
                  return row;
                },
                ONE)
            .disableChaining()
            .assignTimestampsAndWatermarks(
                WatermarkStrategy.<Row>forMonotonousTimestamps()
                    .withIdleness(Duration.ofMillis(100))
                    .withTimestampAssigner((r, t) -> 10));
    fast.union(slow)
        .keyBy(r -> 1, Types.INT)
        .process(new Order(), ONE)
        .sinkTo(new Comparison.Collect());
    Comparison.results.clear();
    local.execute("idle reference");
    assertEquals(List.of("+I[5000]", "+I[2]"), Comparison.results);

    var env = environment();
    timed(env, "right")
        .union(idle(env, "left"))
        .keyBy(r -> 1, Types.INT)
        .process(new Order(), ONE)
        .uid("order")
        .sinkTo(OUT);
    var host = new FakeHost();
    host.add("right", 1000, 1, 8000);
    host.empty(2000);
    host.empty(4000);
    host.add("left", 5000, 2, 10);
    host.restart(new Plan(env.getStreamGraph()), false);
    assertEquals(Comparison.results, host.values(OUT));
  }
}

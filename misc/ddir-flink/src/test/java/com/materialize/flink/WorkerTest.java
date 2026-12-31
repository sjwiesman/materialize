// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file at the root of this repository.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

package com.materialize.flink;

import static org.junit.Assert.*;

import java.util.*;
import org.apache.flink.api.common.eventtime.*;
import org.apache.flink.api.common.functions.*;
import org.apache.flink.api.common.state.*;
import org.apache.flink.api.common.typeinfo.*;
import org.apache.flink.runtime.state.*;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.datastream.*;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.*;
import org.apache.flink.streaming.api.functions.co.*;
import org.apache.flink.types.Row;
import org.apache.flink.util.Collector;
import org.junit.Test;

public class WorkerTest {
  static final Worker.Options OPTIONS = new Worker.Options("public", "job", true, false);

  @Test
  public void example() throws Exception {
    var plan = Runner.capture(WindowSums.class.getName());
    var host = new FakeHost();
    host.add(1000, 1, 100);
    host.add(2000, 2, 9000);
    Worker.run(plan, OPTIONS, host);
    host.add(3000, 1, 100);
    Worker.run(Runner.capture(WindowSums.class.getName()), OPTIONS, host);
    assertEquals(3, host.output.size());
    assertEquals(
        List.of("+I[a, 5000, 2]"),
        host.values(
            new MzSink(
                "window_sums",
                new Column("k", "text"),
                new Column("window_end", "bigint"),
                new Column("total", "bigint"))));
    assertEquals(
        List.of("+I[a, 1, 1]", "+I[a, 2, 2]"),
        host.values(
            new MzSink(
                "running",
                new Column("k", "text"),
                new Column("id", "bigint"),
                new Column("n", "bigint"))));
  }

  @Test
  public void comparison() throws Exception {
    Comparison.compare(false);
  }

  static StreamExecutionEnvironment environment() {
    var env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(1);
    return env;
  }

  static final MzSink OUT = new MzSink("out", new Column("v", "bigint"));
  static final TypeInformation<Row> ONE = Types.ROW(Types.LONG);

  static class Alarm extends KeyedProcessFunction<Long, Row, Row> {
    public void processElement(Row row, Context c, Collector<Row> out) {
      c.timerService().registerProcessingTimeTimer(c.timerService().currentProcessingTime() + 100);
    }

    public void onTimer(long time, OnTimerContext c, Collector<Row> out) {
      out.collect(Row.of(time));
    }
  }

  @Test
  public void processingTimers() throws Exception {
    var env = environment();
    WindowSums.source("events").stream(env)
        .keyBy(r -> (Long) r.getField(0), Types.LONG)
        .process(new Alarm(), ONE)
        .uid("alarm")
        .sinkTo(OUT);
    var host = new FakeHost();
    host.add(1000, 1, 0);
    host.empty(1050);
    host.empty(1200);
    host.restart(new Plan(env.getStreamGraph()), false);
    assertEquals(List.of("+I[1100]"), host.values(OUT));
  }

  static class OperatorCount extends RichMapFunction<Row, Row> implements CheckpointedFunction {
    long count;
    transient ListState<Long> saved;

    public Row map(Row row) {
      return Row.of((Long) row.getField(0) + count++);
    }

    public void snapshotState(FunctionSnapshotContext context) throws Exception {
      saved.update(List.of(count));
    }

    public void initializeState(FunctionInitializationContext context) throws Exception {
      saved =
          context
              .getOperatorStateStore()
              .getListState(new ListStateDescriptor<>("count", Types.LONG));
      if (context.isRestored()) for (long n : saved.get()) count = n;
    }
  }

  static final MapStateDescriptor<String, Long> RULES =
      new MapStateDescriptor<>("rules", Types.STRING, Types.LONG);

  static class Rules extends KeyedBroadcastProcessFunction<String, Row, Row, Row> {
    public void processBroadcastElement(Row row, Context ctx, Collector<Row> out) throws Exception {
      ctx.getBroadcastState(RULES).put((String) row.getField(1), (Long) row.getField(0));
    }

    public void processElement(Row row, ReadOnlyContext ctx, Collector<Row> out) throws Exception {
      out.collect(Row.of(ctx.getBroadcastState(RULES).get(ctx.getCurrentKey())));
    }
  }

  @Test
  public void broadcastAndOperator() throws Exception {
    var env = environment();
    var rules = WindowSums.source("rules").stream(env).broadcast(RULES);
    WindowSums.source("events").stream(env)
        .keyBy(r -> (String) r.getField(1), Types.STRING)
        .connect(rules)
        .process(new Rules(), ONE)
        .uid("rules")
        .map(new OperatorCount(), ONE)
        .uid("op")
        .sinkTo(OUT);
    var host = new FakeHost();
    host.add("rules", 100, 12, 1);
    host.add(200, 1, 2);
    host.add(300, 2, 3);
    host.restart(new Plan(env.getStreamGraph()), false);
    assertEquals(List.of("+I[12]", "+I[13]"), host.values(OUT));
  }

  @Test
  public void asyncState() throws Exception {
    var env = environment();
    WindowSums.source("events").stream(env)
        .map(r -> Row.of(r.getField(0)), ONE)
        .keyBy(r -> 1, Types.INT)
        .enableAsyncState()
        .reduce((x, y) -> Row.of((Long) x.getField(0) + (Long) y.getField(0)))
        .uid("reduce")
        .sinkTo(OUT);
    var host = new FakeHost();
    host.add(100, 1, 1);
    host.add(200, 2, 2);
    host.restart(new Plan(env.getStreamGraph()), false);
    assertEquals(List.of("+I[1]", "+I[3]"), host.values(OUT));
  }

  static class ReadMark extends KeyedProcessFunction<Integer, Row, Row> {
    public void processElement(Row row, Context ctx, Collector<Row> out) {
      out.collect(Row.of(ctx.timerService().currentWatermark()));
    }
  }

  static class Stamp implements WatermarkGenerator<Row>, java.io.Serializable {
    public void onEvent(Row r, long time, WatermarkOutput output) {
      output.emitWatermark(new Watermark(time));
    }

    public void onPeriodicEmit(WatermarkOutput output) {}
  }

  static DataStream<Row> timed(StreamExecutionEnvironment env, String name) {
    return WindowSums.source(name).stream(env)
        .assignTimestampsAndWatermarks(
            WatermarkStrategy.<Row>forGenerator(ctx -> new Stamp())
                .withTimestampAssigner((r, t) -> (Long) r.getField(3)))
        .uid(name);
  }

  @Test
  public void unionAndTwoInputs() throws Exception {
    for (boolean union : new boolean[] {true, false}) {
      var env = environment();
      var left = timed(env, "left");
      var right = timed(env, "right");
      DataStream<Row> merged =
          union
              ? left.union(right)
              : left.connect(right)
                  .process(
                      new CoProcessFunction<Row, Row, Row>() {
                        public void processElement1(Row r, Context ctx, Collector<Row> out) {
                          out.collect(r);
                        }

                        public void processElement2(Row r, Context ctx, Collector<Row> out) {
                          out.collect(r);
                        }
                      },
                      left.getType())
                  .uid("connect");
      merged.keyBy(r -> 1, Types.INT).process(new ReadMark(), ONE).uid("read").sinkTo(OUT);
      var host = new FakeHost();
      host.add("left", 1000, 1, 5000);
      host.add("right", 2000, 2, 3000);
      host.add("right", 3000, 3, 8000);
      host.add("left", 4000, 4, 2000);
      host.restart(new Plan(env.getStreamGraph()), false);
      assertEquals(
          List.of(
              "+I[" + Long.MIN_VALUE + "]", "+I[" + Long.MIN_VALUE + "]", "+I[3000]", "+I[5000]"),
          host.values(OUT));
    }
  }

  static class Expiring extends RichMapFunction<Row, Row> {
    final boolean incompatible;
    transient ValueState<Long> state;

    Expiring(boolean incompatible) {
      this.incompatible = incompatible;
    }

    public void open(OpenContext context) {
      if (incompatible) {
        getRuntimeContext().getState(new ValueStateDescriptor<>("v", Types.STRING));
        return;
      }
      var d = new ValueStateDescriptor<>("v", Types.LONG);
      d.enableTimeToLive(StateTtlConfig.newBuilder(java.time.Duration.ofMillis(100)).build());
      state = getRuntimeContext().getState(d);
    }

    public Row map(Row row) throws Exception {
      long n = state.value() == null ? 1 : state.value() + 1;
      state.update(n);
      return Row.of(n);
    }
  }

  static Plan expiring(String uid, boolean incompatible) {
    var env = environment();
    WindowSums.source("events").stream(env)
        .keyBy(r -> 1, Types.INT)
        .map(new Expiring(incompatible), ONE)
        .uid(uid)
        .sinkTo(OUT);
    return new Plan(env.getStreamGraph());
  }

  @Test
  public void ttlAndUpgrades() throws Exception {
    var host = new FakeHost();
    host.add(1000, 1, 1);
    host.add(1050, 2, 2);
    host.add(1200, 3, 3);
    host.restart(expiring("count", false), false);
    assertEquals(List.of("+I[1]", "+I[2]", "+I[1]"), host.values(OUT));
    host.add(1300, 4, 4);
    var failure =
        assertThrows(
            IllegalStateException.class, () -> Worker.run(expiring("count", true), OPTIONS, host));
    assertTrue(failure.getMessage(), failure.getMessage().contains("serializer"));
    assertThrows(
        IllegalStateException.class, () -> Worker.run(expiring("different", false), OPTIONS, host));
    Worker.run(expiring("different", false), new Worker.Options("public", "job", true, true), host);
    assertEquals(1300, host.last);
  }

  @Test
  public void optimisticCommitAndCompaction() throws Exception {
    var host = new FakeHost();
    var plan = Runner.capture(WindowSums.class.getName());
    host.add(1000, 1, 500);
    host.add(2000, 2, 100);
    Worker.run(plan, new Worker.Options("public", "job", false, false), host);
    assertEquals(0, host.snapshots);
    assertEquals(1, host.output.size());
    assertThrows(IllegalStateException.class, () -> host.commit(1000, 3000, List.of()));
    host.since = 2100;
    assertEquals(
        "410",
        assertThrows(IllegalStateException.class, () -> Worker.run(plan, OPTIONS, host))
            .getMessage());
  }

  @Test
  public void intervalJoin() throws Exception {
    var env = environment();
    var left = timed(env, "left").keyBy(r -> (String) r.getField(1), Types.STRING);
    var right = timed(env, "right").keyBy(r -> (String) r.getField(1), Types.STRING);
    left.intervalJoin(right)
        .between(java.time.Duration.ZERO, java.time.Duration.ofMillis(100))
        .process(
            new ProcessJoinFunction<Row, Row, Row>() {
              public void processElement(Row x, Row y, Context ctx, Collector<Row> out) {
                out.collect(Row.of((Long) x.getField(0) + (Long) y.getField(0)));
              }
            },
            ONE)
        .uid("join")
        .sinkTo(OUT);
    var host = new FakeHost();
    host.add("left", 100, 1, 1);
    host.add("right", 200, 2, 5);
    host.add("right", 300, 3, 200);
    host.restart(new Plan(env.getStreamGraph()), false);
    assertEquals(List.of("+I[3]"), host.values(OUT));
  }

  @Test
  public void channelProgressBetweenPeriodicTicks() throws Exception {
    var host = new FakeHost();
    var plan = Runner.capture(WindowSums.class.getName());
    host.add(100, 1, 10000);
    host.add(250, 2, 1000);
    host.add(500, 3, 16000);
    host.empty(800);
    host.restart(plan, false);
    assertEquals(4, host.output.size());
  }
}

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

import java.time.Duration;
import java.util.*;
import org.apache.flink.api.common.eventtime.*;
import org.apache.flink.api.common.functions.*;
import org.apache.flink.api.common.state.*;
import org.apache.flink.api.common.typeinfo.*;
import org.apache.flink.api.connector.sink2.*;
import org.apache.flink.api.java.tuple.*;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.windowing.assigners.*;
import org.apache.flink.types.Row;
import org.apache.flink.util.*;

final class Comparison {
  static class Punct
      implements java.io.Serializable, WatermarkGenerator<Tuple3<String, Long, Long>> {
    long max = Long.MIN_VALUE + 1000;

    public void onEvent(Tuple3<String, Long, Long> v, long t, WatermarkOutput o) {
      max = Math.max(max, t);
      o.emitWatermark(
          new org.apache.flink.api.common.eventtime.Watermark(t == Long.MAX_VALUE ? t : max - 100));
    }

    public void onPeriodicEmit(WatermarkOutput o) {}
  }

  static final TypeInformation<Tuple3<String, Long, Long>> T =
      Types.TUPLE(Types.STRING, Types.LONG, Types.LONG);
  static final TypeInformation<Tuple3<String, String, Long>> O =
      Types.TUPLE(Types.STRING, Types.STRING, Types.LONG);

  /**
   * Drops duplicates, keeps a list, and reports a gap when a key is quiet for 700 ms of event time.
   */
  public static class Fn
      extends KeyedProcessFunction<String, Tuple3<String, Long, Long>, Tuple3<String, Long, Long>> {
    ValueState<Long> n, at;
    MapState<Long, Boolean> seen;
    ListState<Long> last;

    public void open(OpenContext c) {
      var r = getRuntimeContext();
      n = r.getState(new ValueStateDescriptor<>("n", Types.LONG));
      at = r.getState(new ValueStateDescriptor<>("at", Types.LONG));
      seen = r.getMapState(new MapStateDescriptor<>("seen", Types.LONG, Types.BOOLEAN));
      last = r.getListState(new ListStateDescriptor<>("last", Types.LONG));
    }

    public void processElement(
        Tuple3<String, Long, Long> v, Context c, Collector<Tuple3<String, Long, Long>> o)
        throws Exception {
      if (seen.contains(v.f1)) return;
      seen.put(v.f1, true);
      last.add(v.f1);
      long k = n.value() == null ? 1 : n.value() + 1;
      n.update(k);
      if (at.value() != null) c.timerService().deleteEventTimeTimer(at.value());
      long t = Math.max(v.f2, at.value() == null ? 0 : at.value() - 700) + 700;
      at.update(t);
      c.timerService().registerEventTimeTimer(t);
      o.collect(v);
    }

    public void onTimer(long t, OnTimerContext c, Collector<Tuple3<String, Long, Long>> o)
        throws Exception {
      long s = 0;
      for (long x : last.get()) s += x;
      at.clear();
      last.clear();
      c.output(GAP, Tuple3.of("gap", c.getCurrentKey(), s * 1000 + n.value()));
    }
  }

  static final OutputTag<Tuple3<String, String, Long>> GAP = new OutputTag<>("gap", O);
  static final int N = 6000;

  static List<Tuple3<String, Long, Long>> data() {
    var r = new Random(7);
    var l = new ArrayList<Tuple3<String, Long, Long>>();
    for (int i = 0; i < N; i++)
      l.add(
          Tuple3.of(
              "k" + r.nextInt(40),
              (long) r.nextInt(3000),
              i * 20L - (i % 100 == 0 && i > 1000 ? 9000 : r.nextInt(400)) + 1000));
    return l;
  }

  static DataStream<Row> pipeline(DataStream<Tuple3<String, Long, Long>> input) {
    var a =
        input
            .assignTimestampsAndWatermarks(
                WatermarkStrategy.<Tuple3<String, Long, Long>>forGenerator(z -> new Punct())
                    .withTimestampAssigner((v, t) -> v.f2))
            .uid("wm")
            .filter(v -> v.f2 != Long.MAX_VALUE);
    var p = a.keyBy(v -> v.f0, Types.STRING).process(new Fn(), T).uid("dedupe");
    var tum =
        p.keyBy(v -> v.f0, Types.STRING)
            .window(TumblingEventTimeWindows.of(Duration.ofSeconds(5)))
            .aggregate(
                new AggregateFunction<
                    Tuple3<String, Long, Long>,
                    Tuple2<String, Long>,
                    Tuple3<String, String, Long>>() {
                  public Tuple2<String, Long> createAccumulator() {
                    return Tuple2.of("", 0L);
                  }

                  public Tuple2<String, Long> add(
                      Tuple3<String, Long, Long> v, Tuple2<String, Long> x) {
                    return Tuple2.of(v.f0, x.f1 + v.f1);
                  }

                  public Tuple3<String, String, Long> getResult(Tuple2<String, Long> x) {
                    return Tuple3.of("tumble", x.f0, x.f1);
                  }

                  public Tuple2<String, Long> merge(
                      Tuple2<String, Long> x, Tuple2<String, Long> y) {
                    return Tuple2.of(x.f0, x.f1 + y.f1);
                  }
                },
                Types.TUPLE(Types.STRING, Types.LONG),
                O)
            .uid("tumble");
    var ses =
        p.keyBy(v -> v.f0, Types.STRING)
            .window(EventTimeSessionWindows.withGap(Duration.ofMillis(900)))
            .reduce((x, y) -> Tuple3.of(x.f0, x.f1 + y.f1, 0L))
            .uid("session")
            .map(v -> Tuple3.of("session", v.f0, v.f1), O)
            .uid("map");
    return p.getSideOutput(GAP)
        .union(tum, ses)
        .map(v -> Row.of(v.f0, v.f1, v.f2), Types.ROW(Types.STRING, Types.STRING, Types.LONG))
        .uid("merge");
  }

  static final List<String> results = Collections.synchronizedList(new ArrayList<>());

  static class Collect implements Sink<Row> {
    public SinkWriter<Row> createWriter(WriterInitContext c) {
      return new SinkWriter<>() {
        public void write(Row row, Context context) {
          results.add(row.toString());
        }

        public void flush(boolean end) {}

        public void close() {}
      };
    }
  }

  static void compare(boolean cluster) throws Exception {
    List<Tuple3<String, Long, Long>> values = data();
    values.add(Tuple3.of("", 0L, Long.MAX_VALUE));
    results.clear();
    if (cluster) {
      var local = StreamExecutionEnvironment.createLocalEnvironment(1);
      pipeline(local.fromData(values, T)).sinkTo(new Collect());
      local.execute("reference");
      Collections.sort(results);
      assertTrue(results.size() > 100);
    }
    var env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(1);
    var source = WindowSums.source("events").stream(env);
    var sink =
        new MzSink(
            "out", new Column("kind", "text"), new Column("k", "text"), new Column("v", "bigint"));
    pipeline(
            source.map(
                r -> Tuple3.of((String) r.getField(1), (Long) r.getField(0), (Long) r.getField(3)),
                T))
        .sinkTo(sink);
    var plan = new Plan(env.getStreamGraph());
    for (long mb : new long[] {0, Worker.DEFAULT_CACHE_MB})
      for (int mode = 0; mode < 3; mode++) {
        var host = new FakeHost();
        host.empty(1);
        for (int i = 0; i < values.size(); i += 100) {
          var changes = new ArrayList<Host.Change>();
          int end = Math.min(values.size(), i + 100);
          for (int j = i; j < end; j++) {
            var v = values.get(j);
            String key = "tuple(" + v.f1 + "," + Ddir.string(v.f0) + ",0," + v.f2 + ")";
            changes.add(new Host.Change(key, "tuple()", j + 2, 1));
          }
          host.cuts.add(new Host.Cut(end + 2L, Map.of("events", changes)));
        }
        var options = new Worker.Options("public", "job", true, false, mb);
        if (mode == 0) Worker.run(plan, options, host);
        else host.restart(plan, mode == 2, options);
        var actual = host.values(sink).stream().sorted().toList();
        if (!cluster && results.isEmpty()) {
          results.addAll(actual);
          assertTrue(results.size() > 100);
        }
        assertEquals("mode " + mode, results.size(), actual.size());
        assertEquals(results, actual);
      }
  }
}

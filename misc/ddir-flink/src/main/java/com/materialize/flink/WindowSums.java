// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file at the root of this repository.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

package com.materialize.flink;

import java.time.Duration;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.*;
import org.apache.flink.api.common.state.*;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.windowing.WindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.types.Row;
import org.apache.flink.util.Collector;

public final class WindowSums {
  static MzSource source(String name) {
    return new MzSource(
            name,
            new Column("id", "bigint"),
            new Column("k", "text"),
            new Column("v", "bigint"),
            new Column("ts", "bigint"))
        .by(1)
        .orderBy("ts");
  }

  static final class Dedupe extends RichFilterFunction<Row> {
    private transient ValueState<Boolean> seen;

    public void open(OpenContext c) {
      seen = getRuntimeContext().getState(new ValueStateDescriptor<>("seen", Types.BOOLEAN));
    }

    public boolean filter(Row row) throws Exception {
      if (seen.value() != null) return false;
      seen.update(true);
      return true;
    }
  }

  static final class Count extends RichMapFunction<Row, Row> {
    private transient ValueState<Long> count;

    public void open(OpenContext c) {
      count = getRuntimeContext().getState(new ValueStateDescriptor<>("count", Types.LONG));
    }

    public Row map(Row row) throws Exception {
      Long previous = count.value();
      long n = previous == null ? 1 : previous + 1;
      count.update(n);
      return Row.of(row.getField(1), row.getField(0), n);
    }
  }

  static void build(StreamExecutionEnvironment env) {
    var events =
        source("events").stream(env)
            .assignTimestampsAndWatermarks(
                WatermarkStrategy.<Row>forBoundedOutOfOrderness(Duration.ofSeconds(1))
                    .withTimestampAssigner((r, t) -> (Long) r.getField(3)))
            .uid("timestamps")
            .keyBy(r -> (Long) r.getField(0), Types.LONG)
            .filter(new Dedupe())
            .uid("dedupe")
            .keyBy(r -> (String) r.getField(1), Types.STRING);
    var type = Types.ROW(Types.STRING, Types.LONG, Types.LONG);
    events
        .map(new Count(), type)
        .uid("count")
        .sinkTo(
            new MzSink(
                "running",
                new Column("k", "text"),
                new Column("id", "bigint"),
                new Column("n", "bigint")));
    windows(events);
  }

  static void windows(KeyedStream<Row, String> events) {
    var type = Types.ROW(Types.STRING, Types.LONG, Types.LONG);
    events
        .window(TumblingEventTimeWindows.of(Duration.ofSeconds(5)))
        .reduce(
            (a, b) ->
                Row.of(
                    a.getField(0),
                    a.getField(1),
                    (Long) a.getField(2) + (Long) b.getField(2),
                    a.getField(3)),
            new WindowFunction<Row, Row, String, TimeWindow>() {
              public void apply(
                  String k, TimeWindow window, Iterable<Row> rows, Collector<Row> out) {
                out.collect(Row.of(k, window.getEnd(), rows.iterator().next().getField(2)));
              }
            },
            type)
        .uid("sums")
        .sinkTo(
            new MzSink(
                "window_sums",
                new Column("k", "text"),
                new Column("window_end", "bigint"),
                new Column("total", "bigint")));
  }

  public static void main(String[] args) throws Exception {
    var env = StreamExecutionEnvironment.getExecutionEnvironment();
    if (args.length > 0) env.setParallelism(Integer.parseInt(args[0]));
    build(env);
    env.execute("Window sums");
  }
}

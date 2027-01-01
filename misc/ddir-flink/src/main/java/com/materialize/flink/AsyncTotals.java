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
import org.apache.flink.api.common.state.v2.*;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.util.Collector;

public final class AsyncTotals {
  static class Occurrences extends RichFlatMapFunction<Row, Row> {
    private transient MapState<Long, Long> counts;

    public void open(OpenContext context) {
      counts =
          getRuntimeContext()
              .getMapState(new MapStateDescriptor<>("counts", Types.LONG, Types.LONG));
    }

    public void flatMap(Row row, Collector<Row> out) {
      long id = (long) row.getField(0);
      counts
          .asyncGet(id)
          .thenAccept(
              previous -> {
                long n = previous == null ? 1 : previous + 1;
                counts
                    .asyncPut(id, n)
                    .thenAccept(done -> out.collect(Row.of(row.getField(1), id, n)));
              });
    }
  }

  public static void main(String[] args) throws Exception {
    var env = StreamExecutionEnvironment.getExecutionEnvironment();
    if (args.length > 0) env.setParallelism(Integer.parseInt(args[0]));
    var keyed =
        WindowSums.source("events").stream(env)
            .setParallelism(1)
            .assignTimestampsAndWatermarks(
                WatermarkStrategy.<Row>forBoundedOutOfOrderness(Duration.ofSeconds(1))
                    .withTimestampAssigner((row, t) -> (long) row.getField(3)))
            .setParallelism(1)
            .uid("timestamps")
            .keyBy(row -> (String) row.getField(1), Types.STRING)
            .enableAsyncState();
    keyed
        .flatMap(new Occurrences(), Types.ROW(Types.STRING, Types.LONG, Types.LONG))
        .uid("occurrences")
        .sinkTo(
            new MzSink(
                "occurrences",
                new Column("k", "text"),
                new Column("id", "bigint"),
                new Column("n", "bigint")));
    WindowSums.windows(keyed);
    env.execute("Async totals");
  }
}

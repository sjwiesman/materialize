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
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.cep.CEP;
import org.apache.flink.cep.pattern.Pattern;
import org.apache.flink.cep.pattern.conditions.SimpleCondition;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.types.Row;

public final class CepPairs {
  static SimpleCondition<Row> value(long v) {
    return SimpleCondition.of(row -> (long) row.getField(2) == v);
  }

  static int compare(Row a, Row b) {
    int order = Long.compare((long) a.getField(2), (long) b.getField(2));
    return order != 0 ? order : Long.compare((long) a.getField(0), (long) b.getField(0));
  }

  public static void main(String[] args) throws Exception {
    var env = StreamExecutionEnvironment.getExecutionEnvironment();
    if (args.length > 0) env.setParallelism(Integer.parseInt(args[0]));
    var events =
        WindowSums.source("events").stream(env)
            .setParallelism(1)
            .assignTimestampsAndWatermarks(
                WatermarkStrategy.<Row>forBoundedOutOfOrderness(Duration.ofSeconds(1))
                    .withTimestampAssigner((row, t) -> (long) row.getField(3)))
            .setParallelism(1)
            .uid("timestamps")
            .keyBy(row -> (String) row.getField(1), Types.STRING);
    var pattern =
        Pattern.<Row>begin("a")
            .where(value(1))
            .followedByAny("b")
            .where(value(2))
            .within(Duration.ofSeconds(5));
    CEP.pattern(events, pattern, CepPairs::compare)
        .select(
            match -> {
              Row a = match.get("a").get(0), b = match.get("b").get(0);
              return Row.of(a.getField(1), a.getField(0), b.getField(0));
            },
            Types.ROW(Types.STRING, Types.LONG, Types.LONG))
        .uid("pairs")
        .sinkTo(
            new MzSink(
                "pairs",
                new Column("k", "text"),
                new Column("start_id", "bigint"),
                new Column("end_id", "bigint")));
    env.execute("CEP pairs");
  }
}
